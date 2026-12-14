# setwd("tasks/build_portal_tif_crosswalk/code")
# Normalizes all Chicago Data Portal TIF datasets into a clean crosswalk table ready to join to both
# eLMS legislation (elms_tif_matters.parquet / elms_tif_amendment_parsed.parquet) and Chicago parcel-level
# rezoning filings (data_external/rezoning_filings.csv + rezoning_units.csv + aro_answers.csv).
#
# Preserves the Ward-TIF boundary distinction:
#   - Parcel/site-level records (RDAs, site IGAs, Economic Development TIF projects, SBIF, TIFWorks)
#     receive an exact historical ward via spatial point-in-polygon against the ward map effective on
#     the project's approval/CDC/payment date across all 7 Chicago ward eras (1981, 1986, 1992, 1998,
#     2003, 2015, 2023), falling back to portal-reported ward only when coordinates are missing (ward_source).
#   - District-level records (itemized expenditures, district-wide programs, and multi-ward CTA corridors)
#     are explicitly flagged is_district_level = TRUE and never force-assigned to a single ward.
source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")
source("../../shared/code/normalize_chicago_address.R")
source("../../shared/code/address_segments.R")
source("../../shared/code/street_key.R")
sf::sf_use_s2(FALSE)

# --- Helpers ---
parse_portal_date <- function(x, min_date = as.Date("1984-01-01"), max_date = as.Date("2027-12-31")) {
  x <- trimws(as.character(x))
  x[x == "" | is.na(x)] <- NA_character_
  d <- suppressWarnings(as.Date(substr(x, 1L, 10L)))
  bad <- !is.na(d) & (d < min_date | d > max_date)
  if (any(bad)) {
    cat(sprintf("  [Date Plausibility] Nullified %d out-of-range Portal date(s): %s\n",
      sum(bad), paste(unique(x[bad]), collapse = ", ")))
    d[bad] <- as.Date(NA)
  }
  d
}

parse_wkt_point <- function(wkt) {
  m <- str_match(coalesce(as.character(wkt), ""), "POINT\\s*\\(\\s*(-?[0-9.]+)\\s+(-?[0-9.]+)\\s*\\)")
  tibble(
    longitude = suppressWarnings(as.numeric(m[, 2])),
    latitude = suppressWarnings(as.numeric(m[, 3]))
  )
}

compose_address <- function(num, num_hi, dir, street, stype) {
  num_s <- if_else(!is.na(num_hi) & nzchar(trimws(as.character(num_hi))),
    paste0(trimws(as.character(num)), "-", trimws(as.character(num_hi))),
    trimws(as.character(num)))
  parts <- paste(
    coalesce(num_s, ""),
    coalesce(trimws(as.character(dir)), ""),
    coalesce(trimws(as.character(street)), ""),
    coalesce(trimws(as.character(stype)), "")
  )
  na_if(str_squish(parts), "")
}

norm_tif_name <- function(x) {
  s <- tolower(coalesce(as.character(x), ""))
  s <- gsub("\\bwestem\\b", "western", s)
  s <- gsub("bronzev[a-z]{1,3}le", "bronzeville", s)
  s <- gsub("\\bt\\.?i\\.?f\\.?\\b|redevelopment\\s+project\\s+area|tax\\s+increment\\s+financing|tax\\s+increment|amended\\s+and|community|district", " ", s)
  s <- gsub("[^a-z0-9]+", " ", s)
  na_if(str_squish(s), "")
}

norm_tif_relaxed <- function(x) {
  s <- norm_tif_name(x)
  s <- gsub("\\b(?:conservation|corridor|industrial|commercial|street|avenue|st|ave|and|area|redevelopment|project|the)\\b", " ", coalesce(s, ""))
  na_if(str_squish(s), "")
}

extract_title_tif_name <- function(x) {
  raw <- coalesce(as.character(x), "")
  m <- str_match(
    raw,
    regex(
      "(?:in|within|for|of|to)\\s+(?:the\\s+)?([A-Za-z0-9/&.,'\\- ]{3,60}?)\\s+(?:Redevelopment\\s+Project\\s+Area|T\\.?I\\.?F\\.?\\s+(?:District|Area)|Tax\\s+Increment\\s+Financing\\s+(?:District|Area))",
      ignore_case = TRUE
    )
  )[, 2]
  norm_tif_name(m)
}

tif_districts_match <- function(a, b, b_text = "", a_raw = NULL) {
  check_one <- function(av, bv, txt, ar) {
    parts <- if (!is.na(ar) && grepl(",", ar, fixed = TRUE)) {
      unique(na.omit(norm_tif_name(str_split(ar, ",")[[1]])))
    } else if (!is.na(av) && nchar(av) >= 4L) {
      av
    } else {
      character()
    }
    parts <- parts[nchar(parts) >= 4L]
    if (length(parts) == 0L) return(FALSE)
    txt_l <- tolower(coalesce(txt, ""))
    b_ok <- !is.na(bv) && nchar(bv) >= 4L
    for (p in parts) {
      if (b_ok && (p == bv ||
        (nchar(p) >= 4L && grepl(paste0("\\b", p, "\\b"), bv, perl = TRUE)) ||
        (nchar(bv) >= 4L && grepl(paste0("\\b", bv, "\\b"), p, perl = TRUE)) ||
        (nchar(p) >= 6L && grepl(p, bv, fixed = TRUE)) ||
        (nchar(bv) >= 6L && grepl(bv, p, fixed = TRUE)))) {
        return(TRUE)
      }
      if (nchar(p) >= 6L && grepl(substr(p, 1L, min(nchar(p), 10L)), txt_l, fixed = TRUE)) {
        return(TRUE)
      }
    }
    FALSE
  }
  a_raw_vec <- if (is.null(a_raw)) rep(NA_character_, length(a)) else as.character(a_raw)
  mapply(check_one, a, b, b_text, a_raw_vec, USE.NAMES = FALSE)
}

tif_districts_compatible <- function(a, b, b_text = "", a_raw = NULL) {
  is.na(a) | is.na(b) | tif_districts_match(a, b, b_text, a_raw = a_raw)
}

# Nearby same-street address match (adjacent doors/corner lots within +-pad house numbers on the same street & side)
nearby_segments <- function(left_segments, right_segments, pad = 12L) {
  left_segments |>
    mutate(street_key = str_remove_all(street, " ")) |>
    inner_join(
      right_segments |>
        rename(right_id = id, right_low = low, right_high = high, right_direction = direction, right_side = side) |>
        mutate(street_key = str_remove_all(street, " ")) |>
        select(-street, -type) |>
        tidyr::nest(right = -street_key),
      by = "street_key", relationship = "many-to-one"
    ) |>
    tidyr::unnest(right) |>
    filter(
      (low - pad) <= right_high,
      right_low <= (high + pad),
      is.na(direction) | is.na(right_direction) | direction == right_direction,
      side == "both" | right_side == "both" | side == right_side
    ) |>
    distinct(id, right_id)
}

norm_tif_ref <- function(x) {
  m <- str_extract(toupper(coalesce(as.character(x), "")), "[0-9]{1,3}")
  if_else(!is.na(m), sprintf("T-%03d", as.integer(m)), NA_character_)
}

norm_entity <- function(x) {
  s <- tolower(coalesce(as.character(x), ""))
  s <- gsub("[^a-z0-9]+", " ", s)
  na_if(str_squish(s), "")
}

extract_iga_agency <- function(x) {
  xl <- tolower(coalesce(x, ""))
  case_when(
    grepl("board\\s+of\\s+education|chicago\\s+public\\s+schools|\\bcps\\b|\\bcbe\\b|elementary|\\bhigh\\s+school\\b|\\bhs\\b|\\bes\\b|\\bacademy\\b", xl) ~ "cps",
    grepl("chicago\\s+park\\s+district|\\bcpd\\b|fieldhouse|playlot|splash\\s+pad|playground|park\\s+(?:no\\.?|#)\\s*[0-9]", xl) ~ "park_district",
    grepl("chicago\\s+transit\\s+authority|\\bcta\\b|red\\s+line|blue\\s+line|green\\s+line|brown\\s+line|pink\\s+line", xl) ~ "cta",
    grepl("public\\s+building\\s+commission|\\bpbc\\b|fire\\s+engine", xl) ~ "pbc",
    grepl("chicago\\s+housing\\s+authority|\\bcha\\b", xl) ~ "cha",
    grepl("chicago\\s+public\\s+library|\\bcpl\\b", xl) ~ "cpl",
    grepl("city\\s+colleges|truman\\s+college|malcolm\\s+x|olive[- ]harvey|kennedy[- ]king|wright\\s+college|daley\\s+college", xl) ~ "city_colleges",
    grepl("department\\s+of\\s+transportation|\\bcdot\\b", xl) ~ "cdot",
    TRUE ~ NA_character_
  )
}

agencies_compatible <- function(a, b) {
  is.na(a) | is.na(b) | a == b
}

# --- 1. Load ALL 7 historical & current Chicago Ward maps (1981-2023) and TIF district boundaries ---
load_ward_map <- function(path, map_year) {
  sf_obj <- sf::st_read(path, quiet = TRUE) |> janitor::clean_names()
  ward_col <- intersect(c("ward", "ward_id"), names(sf_obj))[1]
  stopifnot(!is.na(ward_col))
  sf_obj |>
    mutate(ward_num = suppressWarnings(as.integer(as.character(.data[[ward_col]])))) |>
    filter(!is.na(ward_num), ward_num >= 1L, ward_num <= 50L) |>
    sf::st_transform(3435) |>
    sf::st_make_valid() |>
    group_by(ward = ward_num) |>
    summarise(geometry = sf::st_union(geometry), .groups = "drop") |>
    sf::st_make_valid() |>
    mutate(map_year = as.integer(map_year))
}

all_ward_eras <- c(1981L, 1986L, 1992L, 1998L, 2003L, 2015L, 2023L)
ward_maps <- bind_rows(
  load_ward_map("../input/wards_1981_1986.geojson", 1981L),
  load_ward_map("../input/wards_1986_1992.geojson", 1986L),
  load_ward_map("../input/wards_1992_1998.geojson", 1992L),
  load_ward_map("../input/wards_1998_2003.geojson", 1998L),
  load_ward_map("../input/wards_2003_2015.geojson", 2003L),
  load_ward_map("../input/wards_2015_2023.geojson", 2015L),
  load_ward_map("../input/wards_2023_present.geojson", 2023L)
)
stopifnot(nrow(ward_maps) == 350L)

# TIF district <-> Ward overlap table across ALL 7 ward eras (including inactive historical TIF polygons)
tif_hist <- sf::st_read("../input/tif_boundaries_historical.geojson", quiet = TRUE) |>
  janitor::clean_names() |>
  transmute(tif_ref = norm_tif_ref(ref), tif_district = as.character(name), boundary_source = "historical", geometry)
tif_curr <- sf::st_read("../input/tif_boundaries_current.geojson", quiet = TRUE) |>
  janitor::clean_names() |>
  transmute(tif_ref = norm_tif_ref(ref), tif_district = as.character(name), boundary_source = "current", geometry)
tif_inact <- sf::st_read("../input/tif_boundaries_inactive.geojson", quiet = TRUE) |>
  janitor::clean_names() |>
  transmute(tif_ref = norm_tif_ref(ref), tif_district = as.character(name), boundary_source = "inactive", geometry)

tif_polys <- bind_rows(
  tif_curr,
  anti_join(tif_hist, st_drop_geometry(tif_curr), by = "tif_ref")
)
tif_polys <- bind_rows(
  tif_polys,
  anti_join(tif_inact, st_drop_geometry(tif_polys), by = "tif_ref")
) |>
  filter(!is.na(tif_ref)) |>
  sf::st_transform(3435) |>
  sf::st_make_valid() |>
  group_by(tif_ref) |>
  summarise(
    tif_district = first(tif_district),
    boundary_source = first(boundary_source),
    geometry = sf::st_union(geometry),
    .groups = "drop"
  ) |>
  sf::st_make_valid() |>
  mutate(tif_area_sqft = as.numeric(sf::st_area(geometry)))

overlap_detail <- bind_rows(lapply(all_ward_eras, function(yr) {
  w_yr <- filter(ward_maps, map_year == yr) |> select(ward)
  inter <- suppressWarnings(sf::st_intersection(select(tif_polys, tif_ref, tif_district, boundary_source, tif_area_sqft), w_yr))
  inter |>
    mutate(overlap_sqft = as.numeric(sf::st_area(geometry)), area_share = overlap_sqft / tif_area_sqft) |>
    sf::st_drop_geometry() |>
    filter(area_share >= 0.005) |>
    mutate(ward_map_year = yr)
}))

tif_district_ward_overlap <- overlap_detail |>
  arrange(ward_map_year, tif_ref, desc(area_share)) |>
  group_by(map_year = ward_map_year, tif_ref) |>
  summarise(
    tif_district = first(tif_district),
    boundary_source = first(boundary_source),
    n_wards_overlapping = n(),
    wards_list = paste(sort(unique(ward)), collapse = ";"),
    ward_shares_list = paste(sprintf("%d:%.4f", ward, area_share), collapse = ";"),
    primary_ward = first(ward),
    primary_ward_area_share = first(area_share),
    is_single_ward_tif = first(area_share) >= 0.95,
    .groups = "drop"
  ) |>
  arrange(tif_ref, map_year)
SaveData(tif_district_ward_overlap, c("tif_ref", "map_year"), "../output/tif_district_ward_overlap.parquet")

# --- 2. Load TIF status registry (canonical district number <-> name lookup) ---
tif_status <- read_csv("../input/tif_status_eligibility.csv", show_col_types = FALSE) |>
  janitor::clean_names() |>
  transmute(
    tif_number = norm_tif_ref(ref_number),
    tif_district_canonical = tif_district_name,
    tif_district_norm = norm_tif_name(tif_district_name),
    tif_status = status,
    designation_date = parse_portal_date(designation_date),
    expiration_date = parse_portal_date(end_expiration_date, max_date = as.Date("2060-12-31"))
  ) |>
  filter(!is.na(tif_number)) |>
  distinct(tif_district_norm, .keep_all = TRUE)

# --- 3. Load and normalize each Data Portal TIF table ---
# 3a. Funded RDA and IGA Projects (mex4-ppfc)
rda_iga_raw <- read_csv("../input/tif_funded_rda_iga_projects.csv", col_types = cols(.default = col_character()), show_col_types = FALSE)
rda_iga <- rda_iga_raw |>
  mutate(
    portal_record_id = paste0("rda_iga:", trimws(id)),
    portal_source = "funded_rda_iga",
    dev_l = tolower(paste(coalesce(developer, ""), coalesce(project_name, ""), coalesce(project_description, ""))),
    spending_channel = case_when(
      grepl("chicago\\s+public\\s+schools|board\\s+of\\s+education|\\bcps\\b|chicago\\s+park\\s+district|chicago\\s+transit\\s+authority|public\\s+building\\s+commission|chicago\\s+housing\\s+authority|chicago\\s+public\\s+library|department\\s+of\\s+transportation|cdot\\b|\\biga\\b|intergovernmental|city\\s+colleges|metropolitan\\s+water|metropolitan\\s+pier|\\bmpea\\b|illinois\\s+international\\s+port\\s+district|\\belementary\\b|\\bhigh\\s+school\\b|\\bhs\\b|\\bes\\b|\\bacademy\\b|\\bfieldhouse\\b|\\bplaylot\\b|\\bsplash\\s+pad\\b|\\bclarendon\\s+park\\b|\\bmadigan\\s+park\\b|fire\\s+alarm|plumbing\\s+system", dev_l) |
        (is.na(na_if(trimws(developer), "")) & grepl("^cta\\b|public\\s+infrastructure", tolower(trimws(coalesce(project_name, ""))))) ~ "public_iga",
      TRUE ~ "private_rda"
    ),
    is_district_level = FALSE,
    tif_district_norm = norm_tif_name(tif_district),
    developer_entity = na_if(trimws(developer), ""),
    cdc_date = parse_portal_date(cdc_date),
    coc_date_raw = na_if(trimws(coc_date), ""),
    coc_date_parsed = parse_portal_date(coc_date),
    coc_date_implausible_flag = case_when(
      !is.na(coc_date_raw) & is.na(coc_date_parsed) ~ "year_out_of_range",
      !is.na(coc_date_parsed) & !is.na(cdc_date) & coc_date_parsed < (cdc_date - 365L) ~ "precedes_approval_by_over_1yr",
      TRUE ~ NA_character_
    ),
    coc_date = if_else(is.na(coc_date_implausible_flag), coc_date_parsed, as.Date(NA)),
    ordinance_date = as.Date(NA),
    event_date = cdc_date,
    report_year = as.integer(format(cdc_date, "%Y")),
    address_raw = na_if(trimws(address), ""),
    latitude = suppressWarnings(as.numeric(latitude)),
    longitude = suppressWarnings(as.numeric(longitude)),
    portal_reported_ward = suppressWarnings(as.integer(ward)),
    portal_reported_ward = if_else(!is.na(portal_reported_ward) & portal_reported_ward >= 1L & portal_reported_ward <= 50L, portal_reported_ward, NA_integer_),
    approved_amount = suppressWarnings(as.numeric(approved_amount)),
    total_project_cost = suppressWarnings(as.numeric(total_project_cost)),
    current_year_payments = NA_real_,
    cumulative_public_funds = NA_real_,
    affordable_units = suppressWarnings(as.integer(affordable_units)),
    residential_units = NA_integer_
  ) |>
  left_join(select(tif_status, tif_district_norm, tif_number), by = "tif_district_norm", relationship = "many-to-one") |>
  select(
    portal_record_id, portal_source, spending_channel, is_district_level,
    tif_number, tif_district, tif_district_norm, project_name, developer_entity,
    event_date, ordinance_date, cdc_date, coc_date, coc_date_raw, coc_date_implausible_flag, report_year,
    address_raw, latitude, longitude, portal_reported_ward,
    approved_amount, total_project_cost, current_year_payments, cumulative_public_funds,
    affordable_units, residential_units
  )

# 3b. Financial Incentive Projects - (TIF-Funded) Economic Development (iekz-rtng)
econ_raw <- read_csv("../input/tif_economic_development_projects.csv", col_types = cols(.default = col_character()), show_col_types = FALSE)
econ_pts <- parse_wkt_point(econ_raw$location)
econ_dev <- econ_raw |>
  bind_cols(econ_pts) |>
  mutate(
    row_idx = row_number(),
    portal_record_id = paste0("econ_dev:", row_idx),
    portal_source = "economic_development",
    spending_channel = "private_rda",
    is_district_level = FALSE,
    tif_district_norm = norm_tif_name(tif_district),
    developer_entity = na_if(trimws(applicant_name), ""),
    ordinance_date = parse_portal_date(ordinance_approval_date),
    cdc_date = parse_portal_date(rda_approval_date),
    coc_date_raw = na_if(trimws(completion_date), ""),
    coc_date_parsed = parse_portal_date(completion_date),
    ref_appr_dt = coalesce(ordinance_date, cdc_date),
    coc_date_implausible_flag = case_when(
      !is.na(coc_date_raw) & is.na(coc_date_parsed) ~ "year_out_of_range",
      !is.na(coc_date_parsed) & !is.na(ref_appr_dt) & coc_date_parsed < (ref_appr_dt - 365L) ~ "precedes_approval_by_over_1yr",
      TRUE ~ NA_character_
    ),
    coc_date = if_else(is.na(coc_date_implausible_flag), coc_date_parsed, as.Date(NA)),
    event_date = coalesce(ordinance_date, cdc_date, coc_date),
    report_year = as.integer(format(event_date, "%Y")),
    address_raw = compose_address(address_number, address_number_high, street_direction, street_name, street_type),
    portal_reported_ward = suppressWarnings(as.integer(ward)),
    portal_reported_ward = if_else(!is.na(portal_reported_ward) & portal_reported_ward >= 1L & portal_reported_ward <= 50L, portal_reported_ward, NA_integer_),
    approved_amount = suppressWarnings(as.numeric(incentive_amount)),
    total_project_cost = suppressWarnings(as.numeric(total_project_cost)),
    current_year_payments = NA_real_,
    cumulative_public_funds = NA_real_,
    affordable_units = suppressWarnings(as.integer(affordable_residential_units)),
    residential_units = suppressWarnings(as.integer(residential_units))
  ) |>
  left_join(select(tif_status, tif_district_norm, tif_number), by = "tif_district_norm", relationship = "many-to-one") |>
  select(
    portal_record_id, portal_source, spending_channel, is_district_level,
    tif_number, tif_district, tif_district_norm, project_name, developer_entity,
    event_date, ordinance_date, cdc_date, coc_date, coc_date_raw, coc_date_implausible_flag, report_year,
    address_raw, latitude, longitude, portal_reported_ward,
    approved_amount, total_project_cost, current_year_payments, cumulative_public_funds,
    affordable_units, residential_units
  )

# 3c. SBIF Grants (etqr-sz5x)
sbif_raw <- read_csv("../input/tif_sbif_grants.csv", col_types = cols(.default = col_character()), show_col_types = FALSE)
sbif_pts <- parse_wkt_point(sbif_raw$location)
sbif <- sbif_raw |>
  bind_cols(sbif_pts) |>
  mutate(
    row_idx = row_number(),
    portal_record_id = paste0("sbif:", row_idx),
    portal_source = "sbif",
    spending_channel = "sbif",
    is_district_level = FALSE,
    tif_district_norm = norm_tif_name(tif_district),
    developer_entity = na_if(trimws(applicant_name), ""),
    ordinance_date = as.Date(NA),
    cdc_date = parse_portal_date(approval_date),
    coc_date_raw = na_if(trimws(completion_date), ""),
    coc_date = parse_portal_date(completion_date),
    coc_date_implausible_flag = if_else(!is.na(coc_date_raw) & is.na(coc_date), "year_out_of_range", NA_character_),
    event_date = coalesce(cdc_date, coc_date),
    report_year = as.integer(format(event_date, "%Y")),
    address_raw = compose_address(address_number, address_number_high, street_direction, street_name, street_type),
    portal_reported_ward = suppressWarnings(as.integer(ward)),
    portal_reported_ward = if_else(!is.na(portal_reported_ward) & portal_reported_ward >= 1L & portal_reported_ward <= 50L, portal_reported_ward, NA_integer_),
    approved_amount = suppressWarnings(as.numeric(incentive_amount)),
    total_project_cost = suppressWarnings(as.numeric(total_project_cost)),
    current_year_payments = approved_amount,
    cumulative_public_funds = approved_amount,
    affordable_units = NA_integer_,
    residential_units = NA_integer_
  ) |>
  left_join(select(tif_status, tif_district_norm, tif_number), by = "tif_district_norm", relationship = "many-to-one") |>
  select(
    portal_record_id, portal_source, spending_channel, is_district_level,
    tif_number, tif_district, tif_district_norm, project_name, developer_entity,
    event_date, ordinance_date, cdc_date, coc_date, coc_date_raw, coc_date_implausible_flag, report_year,
    address_raw, latitude, longitude, portal_reported_ward,
    approved_amount, total_project_cost, current_year_payments, cumulative_public_funds,
    affordable_units, residential_units
  )

# 3d. TIFWorks Grants (v7gx-e2v6)
tifworks_raw <- read_csv("../input/tif_tifworks_grants.csv", col_types = cols(.default = col_character()), show_col_types = FALSE)
tifworks_pts <- parse_wkt_point(tifworks_raw$location)
tifworks <- tifworks_raw |>
  bind_cols(tifworks_pts) |>
  mutate(
    row_idx = row_number(),
    portal_record_id = paste0("tifworks:", row_idx),
    portal_source = "tifworks",
    spending_channel = "tifworks",
    is_district_level = FALSE,
    tif_district_norm = norm_tif_name(tif_district),
    developer_entity = na_if(trimws(applicant_name), ""),
    ordinance_date = as.Date(NA),
    cdc_date = parse_portal_date(approval_date),
    coc_date_raw = na_if(trimws(completion_date), ""),
    coc_date = parse_portal_date(completion_date),
    coc_date_implausible_flag = if_else(!is.na(coc_date_raw) & is.na(coc_date), "year_out_of_range", NA_character_),
    event_date = coalesce(cdc_date, coc_date),
    report_year = as.integer(format(event_date, "%Y")),
    address_raw = compose_address(address_number, address_number_high, street_direction, street_name, street_type),
    portal_reported_ward = suppressWarnings(as.integer(ward)),
    portal_reported_ward = if_else(!is.na(portal_reported_ward) & portal_reported_ward >= 1L & portal_reported_ward <= 50L, portal_reported_ward, NA_integer_),
    approved_amount = suppressWarnings(as.numeric(incentive_amount)),
    total_project_cost = suppressWarnings(as.numeric(total_project_cost)),
    current_year_payments = approved_amount,
    cumulative_public_funds = approved_amount,
    affordable_units = NA_integer_,
    residential_units = NA_integer_
  ) |>
  left_join(select(tif_status, tif_district_norm, tif_number), by = "tif_district_norm", relationship = "many-to-one") |>
  select(
    portal_record_id, portal_source, spending_channel, is_district_level,
    tif_number, tif_district, tif_district_norm, project_name, developer_entity,
    event_date, ordinance_date, cdc_date, coc_date, coc_date_raw, coc_date_implausible_flag, report_year,
    address_raw, latitude, longitude, portal_reported_ward,
    approved_amount, total_project_cost, current_year_payments, cumulative_public_funds,
    affordable_units, residential_units
  )

# 3e. TIF Annual Report - Projects (72uz-ikdv, 2017-2025)
# District-level programs (SBIF, TIFWorks, NIF, Retail Thrive) are marked is_district_level = TRUE.
# Individual RDA/IGA annual payment rows lack raw coordinates, so we link them within each TIF
# district to located projects in funded_rda_iga / economic_development to inherit coordinates,
# and track Active -> Completed status transitions to supplement actual completion dates.
annual_raw <- read_csv("../input/tif_annual_report_projects.csv", col_types = cols(.default = col_character()), show_col_types = FALSE)
annual_proj <- annual_raw |>
  mutate(
    row_idx = row_number(),
    tif_number = norm_tif_ref(tif_number),
    report_year = suppressWarnings(as.integer(report_year)),
    portal_record_id = paste0("annual_report:", coalesce(tif_number, "UNK"), ":", coalesce(as.character(report_year), "NA"), ":", row_idx),
    portal_source = "annual_report_project",
    pt_l = tolower(coalesce(project_type, "")),
    piga_l = tolower(coalesce(project_iga, "")),
    spending_channel = case_when(
      grepl("small business improvement|sbif", pt_l) ~ "sbif",
      grepl("tif works|tifworks", pt_l) ~ "tifworks",
      grepl("retail\\s+thrive|neighborhood\\s+improvement|\\bnif\\b|industrial\\s+growth\\s+zone|vacant\\s+bldg|vacant\\s+lots", pt_l) ~ "tif_admin_or_plan",
      piga_l == "iga" | grepl("board of education|park district|transit authority|public building|housing authority|public library|city colleges|dot|cdot|\\bcbe\\b|\\bcpd\\b|\\bcta\\b|\\biipd\\b", pt_l) ~ "public_iga",
      grepl("redevelopment agreement", pt_l) | piga_l == "project" ~ "private_rda",
      TRUE ~ "tif_admin_or_plan"
    ),
    is_transit_corridor = grepl("(?i)rpm\\s+phase|red[- ]?purple\\s+modernization|red\\s+line\\s+extension", coalesce(project_name, "")),
    is_district_level = (piga_l == "program") |
      grepl("program|small business improvement|\\bsbif\\b|tif\\s*works|\\bnif\\b|retail\\s+thrive|industrial\\s+growth\\s+zone|vacant\\s+bldg|vacant\\s+lots", pt_l) |
      is_transit_corridor,
    tif_district_norm = norm_tif_name(tif_district),
    annual_report_name = na_if(trimws(annual_report_name), ""),
    annual_report_status = na_if(trimws(status), ""),
    developer_entity = NA_character_,
    ordinance_date = as.Date(NA),
    cdc_date = as.Date(NA),
    coc_date = as.Date(NA),
    coc_date_raw = NA_character_,
    coc_date_implausible_flag = NA_character_,
    event_date = as.Date(paste0(report_year, "-07-01")),
    address_raw = NA_character_,
    latitude = NA_real_,
    longitude = NA_real_,
    portal_reported_ward = NA_integer_,
    approved_amount = NA_real_,
    total_project_cost = NA_real_,
    current_year_payments = suppressWarnings(as.numeric(current_year_payments)),
    cumulative_public_funds = suppressWarnings(as.numeric(public_funds)),
    affordable_units = NA_integer_,
    residential_units = NA_integer_
  )

# Link site-level annual_report_project rows to located funded_rda_iga / economic_development projects.
# Many located projects lack a single exact tif_number (multi-TIF comma lists, naming drift like
# "Kinzie Industrial Conservation Area" vs "Kinzie Industrial Corridor", or blank tif_district),
# so we build a comprehensive multi-TIF reference set per located project from:
#   (a) exact tif_number, (b) spatial intersection/within-150m of tif_polys, and (c) comma-split relaxed TIF names.
loc_targets <- bind_rows(rda_iga, econ_dev) |>
  filter(is.finite(latitude), is.finite(longitude)) |>
  mutate(
    name_norm = norm_entity(project_name),
    dev_norm_tmp = norm_entity(developer_entity),
    match_blob = paste(coalesce(project_name, ""), coalesce(developer_entity, "")),
    loc_agency = if_else(spending_channel == "public_iga", extract_iga_agency(match_blob), NA_character_)
  )

loc_targets_sf <- sf::st_as_sf(loc_targets, coords = c("longitude", "latitude"), crs = 4326, remove = FALSE) |>
  sf::st_transform(3435)
loc_xy <- sf::st_coordinates(loc_targets_sf)
loc_within_tifs <- sf::st_within(loc_targets_sf, tif_polys)
loc_buffer_tifs_raw <- sf::st_is_within_distance(loc_targets_sf, tif_polys, dist = 500)
# Precompute 2015-map and 2023-map wards for located targets so same-campus / same-ward clusters
# (e.g., Amundsen HS with 1 typo address 770m north in same Ward 40, or Pullman Park Retail cluster in Ward 9)
# resolve cleanly without risking cross-ward misassignment.
loc_w15 <- sf::st_join(loc_targets_sf, filter(ward_maps, map_year == 2015L) |> select(w15 = ward), join = sf::st_within, left = TRUE) |>
  sf::st_drop_geometry() |> group_by(portal_record_id) |> slice_head(n = 1L) |> ungroup() |>
  right_join(tibble(portal_record_id = loc_targets$portal_record_id), by = "portal_record_id") |> pull(w15)
loc_w23 <- sf::st_join(loc_targets_sf, filter(ward_maps, map_year == 2023L) |> select(w23 = ward), join = sf::st_within, left = TRUE) |>
  sf::st_drop_geometry() |> group_by(portal_record_id) |> slice_head(n = 1L) |> ungroup() |>
  right_join(tibble(portal_record_id = loc_targets$portal_record_id), by = "portal_record_id") |> pull(w23)

tif_status_relaxed_uniq <- tif_status |>
  mutate(tif_relaxed = norm_tif_relaxed(tif_district_canonical)) |>
  filter(!is.na(tif_relaxed), nchar(tif_relaxed) >= 4L) |>
  group_by(tif_relaxed) |>
  filter(n() == 1L) |>
  ungroup()
relaxed_tif_lookup <- setNames(tif_status_relaxed_uniq$tif_number, tif_status_relaxed_uniq$tif_relaxed)

# Explicit TIF refs (Portal tif_number, comma-split tif_district names, and strict polygon containment)
# kept separate from 500-ft spatial buffer refs so downtown projects never bleed across adjacent TIFs on 1-token matches.
loc_explicit_tifs <- lapply(seq_len(nrow(loc_targets)), function(j) {
  refs <- character()
  if (!is.na(loc_targets$tif_number[j])) refs <- c(refs, loc_targets$tif_number[j])
  in_idx <- loc_within_tifs[[j]]
  if (length(in_idx) > 0L) refs <- c(refs, tif_polys$tif_ref[in_idx])
  td_raw <- loc_targets$tif_district[j]
  if (!is.na(td_raw) && nzchar(td_raw)) {
    parts <- trimws(str_split(td_raw, ",")[[1]])
    for (p in parts) {
      pn <- norm_tif_name(p)
      pr <- norm_tif_relaxed(p)
      if (!is.na(pn)) {
        m1 <- tif_status$tif_number[tif_status$tif_district_norm == pn]
        if (length(m1) == 1L) refs <- c(refs, m1)
      }
      if (!is.na(pr) && pr %in% names(relaxed_tif_lookup)) {
        refs <- c(refs, unname(relaxed_tif_lookup[pr]))
      }
    }
  }
  unique(refs[!is.na(refs)])
})

loc_buffer_only_tifs <- lapply(seq_len(nrow(loc_targets)), function(j) {
  b_idx <- loc_buffer_tifs_raw[[j]]
  if (length(b_idx) == 0L) return(character())
  setdiff(unique(tif_polys$tif_ref[b_idx]), loc_explicit_tifs[[j]])
})

singularize_ar <- function(toks) {
  if_else(nchar(toks) >= 5L & grepl("[^sui]s$", toks), sub("s$", "", toks), toks)
}

ar_stop <- unique(singularize_ar(c(
  "chicago", "redevelopment", "development", "agreement", "project", "phase", "partners",
  "partnership", "limited", "company", "corp", "corporation", "incorporated", "associates",
  "ventures", "properties", "holdings", "group", "center", "housing", "community", "apartments",
  "homes", "school", "elementary", "high", "academy", "park", "playground", "playlot", "fieldhouse",
  "north", "south", "east", "west", "street", "avenue", "road", "boulevard", "drive", "place",
  "illinois", "fund", "funds", "grant", "loan", "assistance", "increment", "financing", "area",
  "public", "building", "commission", "board", "education", "district", "authority", "city",
  "intergovernmental", "iga", "cps", "cbe", "cpd", "cta", "pbc", "cha", "cdot", "tif", "rda",
  "improvements", "improvement", "renovation", "rehab", "rehabilitation", "construction",
  "expansion", "roof", "masonry", "chimney", "stack", "alarm", "fire", "plumbing", "mechanical",
  "boiler", "hvac", "window", "windows", "campus", "branch", "annex", "site", "various",
  "llc", "llp", "inc", "ltd", "nfp", "the", "and", "for", "with", "new", "property", "acquisition",
  "ada", "bas", "tech", "amendment", "health", "court", "square"
)))

ar_toks <- function(x) {
  s <- tolower(coalesce(x, ""))
  s <- gsub("['’]s\\b", "", s)
  s <- gsub("\\btheatre\\b", "theater", s)
  s <- gsub("\\bhumbolt\\b", "humboldt", s)
  s <- gsub("[-/]", " ", s)
  toks <- unique(c(
    str_extract_all(s, "\\bhq\\b|[a-z0-9]{3,}")[[1]],
    str_extract_all(s, "\\b[0-9]{2}(?=\\s+[nsew]\\.?\\s)")[[1]]
  ))
  toks <- toks[!grepl("^(?:19[89][0-9]|20[0-3][0-9])$", toks)]
  toks <- unique(singularize_ar(toks))
  setdiff(toks, ar_stop)
}

ar_qualifiers <- function(x) {
  s <- tolower(coalesce(x, ""))
  unique(str_extract_all(s, "(?:\\b[49]%|\\b(?:ii|iii|iv|1a|1b|1c|2a|2b|hq)\\b)")[[1]])
}

# Check whether a set of candidate located rows are all at the same physical site (<= 250m max spread)
candidates_same_site <- function(cand_indices, max_dist_m = 250) {
  if (length(cand_indices) <= 1L) return(TRUE)
  dx <- outer(loc_xy[cand_indices, 1], loc_xy[cand_indices, 1], "-")
  dy <- outer(loc_xy[cand_indices, 2], loc_xy[cand_indices, 2], "-")
  max(sqrt(dx^2 + dy^2)) * 0.3048 <= max_dist_m
}

loc_tok_list <- lapply(loc_targets$match_blob, ar_toks)
loc_qual_list <- lapply(loc_targets$match_blob, ar_qualifiers)
ar_site_idx <- which(!annual_proj$is_district_level)
ar_linked_id <- rep(NA_character_, nrow(annual_proj))

for (idx in ar_site_idx) {
  a_tref <- annual_proj$tif_number[idx]
  a_tnorm <- annual_proj$tif_district_norm[idx]
  a_ch <- annual_proj$spending_channel[idx]
  a_blob <- paste(coalesce(annual_proj$project_name[idx], ""), coalesce(annual_proj$annual_report_name[idx], ""))
  a_ag <- if (a_ch == "public_iga") extract_iga_agency(paste(a_blob, annual_proj$project_type[idx])) else NA_character_
  a_n1 <- norm_entity(annual_proj$project_name[idx])
  a_n2 <- norm_entity(annual_proj$annual_report_name[idx])

  in_explicit_tif <- vapply(seq_len(nrow(loc_targets)), function(j) {
    (!is.na(a_tref) && a_tref %in% loc_explicit_tifs[[j]]) ||
      (!is.na(a_tnorm) && !is.na(loc_targets$tif_district_norm[j]) && loc_targets$tif_district_norm[j] == a_tnorm)
  }, logical(1))
  in_buffer_tif <- vapply(seq_len(nrow(loc_targets)), function(j) {
    !is.na(a_tref) && a_tref %in% loc_buffer_only_tifs[[j]]
  }, logical(1))
  has_no_explicit_tif <- lengths(loc_explicit_tifs) == 0L

  # Primary candidate pool: exact/declared TIF match (plus buffer-only when located project has blank TIF, e.g., New South Loop ES)
  cands <- which(
    loc_targets$spending_channel == a_ch &
      agencies_compatible(a_ag, loc_targets$loc_agency) &
      (in_explicit_tif | (in_buffer_tif & has_no_explicit_tif))
  )
  # Secondary cross-TIF boundary pool (only permitted when >= 2 distinctive tokens overlap, e.g., adjacent-TIF streetscape/campus transfers)
  buf_cands <- which(
    loc_targets$spending_channel == a_ch &
      agencies_compatible(a_ag, loc_targets$loc_agency) &
      in_buffer_tif & !has_no_explicit_tif
  )

  # Tier 1: exact normalized name equality (within TIF first, then cross-TIF exact name fallback)
  if (length(cands) > 0L) {
    ex_hit <- cands[
      (!is.na(a_n1) & (loc_targets$name_norm[cands] %in% a_n1 | loc_targets$dev_norm_tmp[cands] %in% a_n1)) |
        (!is.na(a_n2) & (loc_targets$name_norm[cands] %in% a_n2 | loc_targets$dev_norm_tmp[cands] %in% a_n2))
    ]
    if (length(ex_hit) >= 1L) {
      ar_linked_id[idx] <- loc_targets$portal_record_id[ex_hit[1]]
      next
    }
  } else {
    ex_global <- which(
      loc_targets$spending_channel == a_ch &
        agencies_compatible(a_ag, loc_targets$loc_agency) & (
          (!is.na(a_n1) & nchar(a_n1) >= 8L & (loc_targets$name_norm %in% a_n1 | loc_targets$dev_norm_tmp %in% a_n1)) |
            (!is.na(a_n2) & nchar(a_n2) >= 8L & (loc_targets$name_norm %in% a_n2 | loc_targets$dev_norm_tmp %in% a_n2))
        )
    )
    if (length(ex_global) >= 1L && candidates_same_site(ex_global)) {
      ar_linked_id[idx] <- loc_targets$portal_record_id[ex_global[1]]
      next
    }
  }

  # Tier 2: distinctive project/entity token overlap within the same TIF district, channel & agency
  at <- ar_toks(a_blob)
  if (length(at) == 0L) next
  ov <- if (length(cands) > 0L) vapply(cands, function(j) length(intersect(at, loc_tok_list[[j]])), integer(1)) else integer()
  best_ov <- if (length(ov) > 0L) max(ov) else 0L
  if (best_ov == 0L) {
    # Allow adjacent-TIF boundary match ONLY with >= 2 distinctive overlapping tokens (blocks 1-token downtown bleeds)
    if (length(buf_cands) > 0L) {
      b_ov <- vapply(buf_cands, function(j) length(intersect(at, loc_tok_list[[j]])), integer(1))
      if (max(b_ov) >= 2L) {
        top_b <- buf_cands[b_ov == max(b_ov)]
        if (length(top_b) == 1L || candidates_same_site(top_b)) {
          ar_linked_id[idx] <- loc_targets$portal_record_id[top_b[1]]
        }
      }
    }
    next
  }

  top_cands <- cands[ov == best_ov]
  if (length(top_cands) == 1L) {
    ar_linked_id[idx] <- loc_targets$portal_record_id[top_cands[1]]
    next
  }

  # Tie-breaker 1: phase / tax-credit / qualifier overlap (e.g. 4%, 9%, II, III, HQ)
  aq <- ar_qualifiers(a_blob)
  if (length(aq) > 0L) {
    q_ov <- vapply(top_cands, function(j) length(intersect(aq, loc_qual_list[[j]])), integer(1))
    if (max(q_ov) > 0L) {
      top_cands <- top_cands[q_ov == max(q_ov)]
    }
  }

  # Accept if unambiguous OR if all tied candidates are at the exact same physical site (<= 250m)
  # OR sit in the exact same ward within 1,000m (picking the modal coordinate, e.g., Amundsen HS, Pullman Park)
  if (length(top_cands) == 1L || candidates_same_site(top_cands)) {
    ar_linked_id[idx] <- loc_targets$portal_record_id[top_cands[1]]
  } else {
    yr_w <- if (!is.na(annual_proj$report_year[idx]) && annual_proj$report_year[idx] >= 2023L) loc_w23[top_cands] else loc_w15[top_cands]
    if (all(!is.na(yr_w)) && length(unique(yr_w)) == 1L && candidates_same_site(top_cands, max_dist_m = 1000)) {
      coord_keys <- paste0(round(loc_targets$latitude[top_cands], 4), ",", round(loc_targets$longitude[top_cands], 4))
      modal_key <- names(sort(table(coord_keys), decreasing = TRUE))[1]
      pick_j <- top_cands[which(coord_keys == modal_key)[1]]
      ar_linked_id[idx] <- loc_targets$portal_record_id[pick_j]
    } else if (best_ov >= 2L) {
      # Prefer the candidate with the smallest total token set (highest Jaccard precision) only if uniquely highest
      jacc <- vapply(top_cands, function(j) best_ov / max(1L, length(union(at, loc_tok_list[[j]]))), numeric(1))
      if (sum(jacc == max(jacc)) == 1L && max(jacc) >= 0.5) {
        ar_linked_id[idx] <- loc_targets$portal_record_id[top_cands[which.max(jacc)]]
      }
    }
  }
}

annual_proj <- annual_proj |>
  mutate(linked_portal_project_id = ar_linked_id) |>
  left_join(
    select(loc_targets, linked_portal_project_id = portal_record_id,
      loc_addr = address_raw, loc_lat = latitude, loc_lon = longitude, loc_dev = developer_entity),
    by = "linked_portal_project_id", relationship = "many-to-one"
  ) |>
  mutate(
    address_raw = coalesce(address_raw, loc_addr),
    latitude = coalesce(latitude, loc_lat),
    longitude = coalesce(longitude, loc_lon),
    developer_entity = coalesce(developer_entity, loc_dev)
  ) |>
  select(
    portal_record_id, portal_source, spending_channel, is_district_level, is_transit_corridor,
    tif_number, tif_district, tif_district_norm, project_name, developer_entity,
    event_date, ordinance_date, cdc_date, coc_date, coc_date_raw, coc_date_implausible_flag, report_year,
    address_raw, latitude, longitude, portal_reported_ward,
    approved_amount, total_project_cost, current_year_payments, cumulative_public_funds,
    affordable_units, residential_units,
    linked_portal_project_id, annual_report_status
  )

cat(sprintf(
  "Annual report site-level payment rows linked to located projects: %d / %d (%.1f%%).\n",
  sum(!is.na(annual_proj$linked_portal_project_id)),
  sum(!annual_proj$is_district_level),
  100 * sum(!is.na(annual_proj$linked_portal_project_id)) / max(1L, sum(!annual_proj$is_district_level))
))

# 3f. Itemized List of Expenditures (umwj-yc4m, district-year level, 2017-2025)
itemized_raw <- read_csv("../input/tif_itemized_expenditures.csv", col_types = cols(.default = col_character()), show_col_types = FALSE)
exp_cols <- setdiff(names(itemized_raw), c("tif_number", "tif_district", "report_year"))
itemized_exp <- itemized_raw |>
  mutate(across(all_of(exp_cols), ~ coalesce(suppressWarnings(as.numeric(.x)), 0))) |>
  mutate(
    tif_number = norm_tif_ref(tif_number),
    report_year = suppressWarnings(as.integer(report_year)),
    row_idx = row_number(),
    portal_record_id = paste0("itemized_exp:", coalesce(tif_number, "UNK"), ":", coalesce(as.character(report_year), "NA"), ":", row_idx),
    portal_source = "itemized_expenditures",
    spending_channel = "tif_admin_or_plan",
    is_district_level = TRUE,
    tif_district_norm = norm_tif_name(tif_district),
    project_name = paste0(tif_district, " FY", report_year, " Itemized Expenditures"),
    developer_entity = NA_character_,
    ordinance_date = as.Date(NA),
    cdc_date = as.Date(NA),
    coc_date = as.Date(NA),
    coc_date_raw = NA_character_,
    coc_date_implausible_flag = NA_character_,
    event_date = as.Date(paste0(report_year, "-07-01")),
    address_raw = NA_character_,
    latitude = NA_real_,
    longitude = NA_real_,
    portal_reported_ward = NA_integer_,
    approved_amount = NA_real_,
    total_project_cost = NA_real_,
    current_year_payments = rowSums(across(all_of(exp_cols))),
    cumulative_public_funds = NA_real_,
    affordable_units = NA_integer_,
    residential_units = NA_integer_
  ) |>
  select(
    portal_record_id, portal_source, spending_channel, is_district_level,
    tif_number, tif_district, tif_district_norm, project_name, developer_entity,
    event_date, ordinance_date, cdc_date, coc_date, coc_date_raw, coc_date_implausible_flag, report_year,
    address_raw, latitude, longitude, portal_reported_ward,
    approved_amount, total_project_cost, current_year_payments, cumulative_public_funds,
    affordable_units, residential_units
  )

# Combine all normalized Portal sources
portal_all <- bind_rows(rda_iga, econ_dev, sbif, tifworks, annual_proj, itemized_exp) |>
  mutate(
    developer_norm = norm_entity(developer_entity),
    address_norm = normalize_address(address_raw),
    street_key = street_key(address_raw),
    era = case_when(
      is.na(event_date) ~ "date_missing",
      event_date < as.Date("1990-01-01") ~ "pre_1990",
      event_date < as.Date("2010-12-01") ~ "1990_2010_pre_elms",
      TRUE ~ "2010_present_elms"
    ),
    # Effective dates use exact City Council inauguration dates (when aldermen elected under each map
    # actually took office), not referendum/adoption dates (Ketchum 1986 special-election wards refined below).
    map_year = case_when(
      is.na(event_date) | event_date < as.Date("1981-01-01") ~ NA_integer_,
      event_date < as.Date("1987-04-16") ~ 1981L,
      event_date < as.Date("1995-05-01") ~ 1986L,
      event_date < as.Date("1999-05-03") ~ 1992L,
      event_date < as.Date("2003-05-05") ~ 1998L,
      event_date < as.Date("2015-05-18") ~ 2003L,
      event_date < as.Date("2023-05-15") ~ 2015L,
      TRUE ~ 2023L
    )
  )
stopifnot(!anyDuplicated(portal_all$portal_record_id))

# --- 4. Historical spatial ward assignment (ALL 7 ward eras 1981-2023) and alderman lookup (1983-2026) ---
located_rows <- portal_all |>
  filter(!is_district_level, is.finite(latitude), is.finite(longitude), !is.na(map_year)) |>
  sf::st_as_sf(coords = c("longitude", "latitude"), crs = 4326, remove = FALSE) |>
  sf::st_transform(3435)

spatial_wards <- bind_rows(lapply(all_ward_eras, function(yr) {
  pts_yr <- filter(located_rows, map_year == yr)
  if (nrow(pts_yr) == 0L) return(NULL)
  w_yr <- filter(ward_maps, map_year == yr) |> select(historical_ward = ward)
  joined <- sf::st_join(pts_yr, w_yr, join = sf::st_within, left = TRUE)
  res <- sf::st_drop_geometry(joined) |>
    group_by(portal_record_id) |>
    slice_head(n = 1L) |>
    ungroup() |>
    select(portal_record_id, historical_ward) |>
    mutate(historical_ward_nearest_150m = FALSE)

  # Fallback for city-border street-centerline points (e.g., Cicero Ave / 95th & Western / Howard St)
  # sitting within 150 meters (~492 ft in EPSG:3435) of a digitized ward polygon edge.
  miss_ids <- res$portal_record_id[is.na(res$historical_ward)]
  if (length(miss_ids) > 0L) {
    miss_pts <- filter(pts_yr, portal_record_id %in% miss_ids)
    near_idx <- sf::st_nearest_feature(miss_pts, w_yr)
    near_dist_m <- as.numeric(sf::st_distance(miss_pts, w_yr[near_idx, ], by_element = TRUE)) * 0.3048
    ok <- is.finite(near_dist_m) & near_dist_m <= 150
    if (any(ok)) {
      fix_tbl <- tibble(
        portal_record_id = miss_pts$portal_record_id[ok],
        fix_ward = w_yr$historical_ward[near_idx[ok]]
      )
      res <- res |>
        left_join(fix_tbl, by = "portal_record_id", relationship = "one-to-one") |>
        mutate(
          historical_ward_nearest_150m = is.na(historical_ward) & !is.na(fix_ward),
          historical_ward = coalesce(historical_ward, fix_ward)
        ) |>
        select(-fix_ward)
    }
  }
  res
}))
stopifnot(!anyDuplicated(spatial_wards$portal_record_id))

# Exact Ketchum v. Byrne special-election refinement (Apr 9, 1986 - Apr 15, 1987):
# The 7 wards redrawn by court order and filled via the Mar 18 / Apr 29, 1986 special elections
# (Wards 15, 18, 22, 25, 26, 31, 37) used the 1986 boundaries a year before the Apr 16, 1987
# full-council inauguration; all other 43 wards remained on the 1981 map until Apr 16, 1987.
ketchum_wards <- c(15L, 18L, 22L, 25L, 26L, 31L, 37L)
ketchum_pts <- located_rows |>
  filter(event_date >= as.Date("1986-04-09"), event_date < as.Date("1987-04-16"))
if (nrow(ketchum_pts) > 0L) {
  w86 <- filter(ward_maps, map_year == 1986L) |> select(ward86 = ward)
  kj <- sf::st_join(ketchum_pts, w86, join = sf::st_within, left = TRUE) |>
    sf::st_drop_geometry() |>
    group_by(portal_record_id) |>
    slice_head(n = 1L) |>
    ungroup() |>
    filter(ward86 %in% ketchum_wards) |>
    select(portal_record_id, ketchum_ward86 = ward86)
  if (nrow(kj) > 0L) {
    spatial_wards <- spatial_wards |>
      left_join(kj, by = "portal_record_id", relationship = "one-to-one") |>
      mutate(historical_ward = coalesce(ketchum_ward86, historical_ward)) |>
      select(-ketchum_ward86)
    portal_all <- portal_all |>
      mutate(map_year = if_else(portal_record_id %in% kj$portal_record_id, 1986L, map_year))
  }
}

# Single-ward TIF fallback (strictly >= 95% area in one ward in that date's historical ward map)
single_ward_tifs <- tif_district_ward_overlap |>
  filter(is_single_ward_tif) |>
  select(tif_number = tif_ref, map_year, single_ward_tif_ward = primary_ward)

alderman_terms <- read_csv(
  "../input/chicago_alderman_terms.csv",
  col_types = cols(ward = col_integer(), alderman = col_character(), start_date = col_date(), end_date = col_date())
)

portal_all <- portal_all |>
  left_join(spatial_wards, by = "portal_record_id", relationship = "one-to-one") |>
  left_join(single_ward_tifs, by = c("tif_number", "map_year"), relationship = "many-to-one") |>
  mutate(
    ward = case_when(
      !is.na(historical_ward) ~ historical_ward,
      !is_district_level & !is.na(portal_reported_ward) ~ portal_reported_ward,
      !is.na(single_ward_tif_ward) ~ single_ward_tif_ward,
      TRUE ~ NA_integer_
    ),
    ward_source = case_when(
      is_transit_corridor %in% TRUE ~ "multi_ward_transit_corridor",
      portal_source == "annual_report_project" & !is.na(historical_ward) ~ "linked_located_project",
      !is.na(historical_ward) & (historical_ward_nearest_150m %in% TRUE) ~ "spatial_nearest_ward_within_150m",
      !is.na(historical_ward) ~ "spatial_historical_ward_map",
      !is_district_level & !is.na(portal_reported_ward) ~ "portal_reported_ward_fallback",
      !is.na(single_ward_tif_ward) ~ "single_ward_tif_district",
      is_district_level ~ "district_level_multi_ward",
      TRUE ~ "unlocated"
    )
  ) |>
  select(-single_ward_tif_ward, -historical_ward_nearest_150m, -is_transit_corridor)

alderman_match <- portal_all |>
  filter(!is.na(ward), !is.na(event_date)) |>
  select(portal_record_id, ward, event_date) |>
  inner_join(
    alderman_terms,
    by = join_by(ward, between(event_date, start_date, end_date)),
    relationship = "many-to-one"
  ) |>
  select(portal_record_id, alderman)
stopifnot(!anyDuplicated(alderman_match$portal_record_id))

portal_all <- portal_all |>
  left_join(alderman_match, by = "portal_record_id", relationship = "one-to-one")

# --- 5. Link Portal RDA/IGA & Economic Development projects to eLMS TIF matters ---
elms_matters <- arrow::read_parquet("../input/elms_tif_matters.parquet")
elms_parsed <- arrow::read_parquet("../input/elms_tif_amendment_parsed.parquet")

elms_site_meta <- elms_matters |>
  filter(type == "Ordinance", spending_channel %in% c("private_rda", "public_iga")) |>
  left_join(
    select(elms_parsed, matter_id, is_rda_amendment, parsed_tif = tif_district_name,
      parsed_dev = developer_entity, property_addresses, pins),
    by = "matter_id",
    relationship = "one-to-one"
  ) |>
  mutate(
    elms_tif_norm = coalesce(norm_tif_name(parsed_tif), extract_title_tif_name(title)),
    elms_entity_text = paste(coalesce(parsed_dev, ""), coalesce(title, "")),
    elms_addr_str = vapply(seq_len(n()), function(k) {
      arr <- property_addresses[[k]]
      if (is.null(arr) || length(arr) == 0L) NA_character_ else paste(arr, collapse = "; ")
    }, character(1)),
    # Also extract street address directly from eLMS title for IGAs not in parse_rda_amendments
    title_addr = str_extract(coalesce(title, ""), "[0-9]{1,5}(?:-[0-9]{1,5})?\\s+[NSEW]\\.?\\s+[A-Za-z0-9'. ]+?\\s+(?:Ave|St|Rd|Blvd|Dr|Pl|Ct|Pkwy|Ter|Hwy|Ln|Way|Broadway)\\b"),
    elms_all_addr = na_if(paste(coalesce(elms_addr_str, ""), coalesce(title_addr, ""), sep = "; "), "; ")
  )

portal_linkable <- portal_all |>
  filter(portal_source %in% c("funded_rda_iga", "economic_development"))

# Shared token & IGA-agency helpers to prevent cross-agency and generic-street/mechanical false positives
link_stop_tokens <- c(
  "chicago", "redevelopment", "development", "agreement", "project", "phase", "partners",
  "partnership", "limited", "company", "corp", "corporation", "incorporated", "associates",
  "ventures", "properties", "holdings", "group", "center", "housing", "community", "apartments",
  "homes", "school", "elementary", "high", "academy", "park", "playground", "playlot", "fieldhouse",
  "north", "south", "east", "west", "street", "avenue", "road", "boulevard", "drive", "place",
  "illinois", "fund", "funds", "grant", "loan", "assistance", "increment", "financing", "area",
  "amendment", "first", "second", "third", "fourth", "fifth", "with", "from", "that", "this",
  "public", "building", "commission", "board", "education", "district", "authority", "city", "near",
  "lake", "river", "central", "industrial", "commercial", "mixed", "senior", "affordable", "rehab",
  "rehabilitation", "construction", "renovation", "expansion", "improvements", "facility", "property",
  "intergovernmental", "allocation", "eligible", "costs", "site", "various", "preservation", "family",
  "multi", "income", "unit", "units", "retail", "office", "branch", "station", "line", "transit",
  "fire", "alarm", "system", "plumbing", "roof", "boiler", "chimney", "window", "windows", "facade",
  "masonry", "turf", "athletic", "field", "campus", "annex", "addition", "heating", "cooling", "hvac",
  "electrical", "mechanical", "elevator", "kitchen", "library", "green", "blue", "brown", "orange",
  "purple", "pink", "yellow", "village", "square", "plaza", "tower", "towers", "residences", "commons",
  "terrace", "gardens", "estates", "court", "manor", "lofts", "crossing", "point", "corridor",
  "lasalle", "state", "clark", "dearborn", "halsted", "western", "ashland", "pulaski", "cicero",
  "cottage", "grove", "broadway", "roosevelt", "michigan", "milwaukee", "kedzie", "damen", "diversey",
  "lawrence", "irving", "addison", "belmont", "fullerton", "armitage", "division", "grand", "madison",
  "monroe", "adams", "jackson", "harrison", "polk", "taylor", "cermak", "archer", "pershing",
  "garfield", "marquette", "stony", "island", "healthy", "life", "rich", "bond", "bonds", "revenue",
  "note", "notes", "series", "issuance", "provision", "execution", "authorization", "designation",
  "developer", "owner", "manager", "realty", "investments", "enterprises", "services", "holdings",
  "stack", "reduction", "replacement", "repairs", "targeted", "structural", "height", "classical",
  "metropolitan", "neighborhood", "initiatives", "shopping", "theatre", "theater", "kinzie",
  "desplaines", "wacker", "fulton", "canal", "clinton", "jefferson", "randolph", "washington",
  "wabash", "webster", "lincoln", "elston", "kimball", "crawford", "harlem", "austin", "devon",
  "peterson", "foster", "montrose", "sheridan", "howard", "touhy", "pratt", "ridge",
  "47th", "55th", "63rd", "71st", "79th", "87th", "95th", "111th", "119th", "infrastructure"
)

distinctive_tokens <- function(x) {
  toks <- unique(str_extract_all(tolower(gsub("[-/]", " ", coalesce(x, ""))), "[a-z0-9]{4,}")[[1]])
  toks <- toks[!grepl("^[0-9]{4}$", toks)]
  setdiff(toks, link_stop_tokens)
}

portal_linkable <- portal_linkable |>
  mutate(portal_agency = if_else(spending_channel == "public_iga", extract_iga_agency(paste(project_name, developer_entity)), NA_character_))

elms_site_meta <- elms_site_meta |>
  mutate(elms_agency = if_else(spending_channel == "public_iga", extract_iga_agency(elms_entity_text), NA_character_))

# 5a. Link via overlapping normalized Chicago address segments (plus adjacent-door +-12 numbers within +-180d)
portal_segs <- address_segments(portal_linkable$portal_record_id, portal_linkable$address_raw)
elms_segs <- address_segments(elms_site_meta$matter_id, elms_site_meta$elms_all_addr)

exact_addr_pairs <- overlapping_segments(portal_segs, elms_segs, same_type = FALSE) |>
  mutate(addr_match_type = "address_segment_overlap")
near_addr_pairs <- nearby_segments(portal_segs, elms_segs, pad = 12L) |>
  anti_join(exact_addr_pairs, by = c("id", "right_id")) |>
  mutate(addr_match_type = "adjacent_address_overlap")

addr_links <- bind_rows(exact_addr_pairs, near_addr_pairs) |>
  rename(portal_record_id = id, matter_id = right_id) |>
  inner_join(
    select(portal_linkable, portal_record_id, portal_source, spending_channel, portal_agency,
      tif_district, tif_district_norm, project_name, developer_entity, cdc_date, ordinance_date, coc_date, event_date),
    by = "portal_record_id", relationship = "many-to-one"
  ) |>
  inner_join(
    select(elms_site_meta, matter_id, record_number, elms_channel = spending_channel, elms_agency,
      introduction_date, passed_date, final_action_date, is_rda_amendment, elms_tif_norm, elms_entity_text),
    by = "matter_id", relationship = "many-to-one"
  ) |>
  mutate(
    elms_act_dt = coalesce(passed_date, final_action_date, introduction_date),
    portal_ref_dt = coalesce(ordinance_date, cdc_date),
    days_cdc_to_elms_intro = as.integer(introduction_date - portal_ref_dt),
    days_portal_to_elms_act = as.integer(elms_act_dt - portal_ref_dt),
    days_elms_passed_to_coc = as.integer(coc_date - coalesce(passed_date, final_action_date)),
    addr_tok_ov = mapply(function(a, b) length(intersect(distinctive_tokens(a), distinctive_tokens(b))),
      paste(project_name, developer_entity), elms_entity_text),
    tif_ok = tif_districts_compatible(tif_district_norm, elms_tif_norm, elms_entity_text, a_raw = tif_district),
    link_method = addr_match_type
  ) |>
  filter(
    spending_channel == elms_channel,
    agencies_compatible(portal_agency, elms_agency),
    # Public IGAs always require a tight +-60d window (even on adjacent-lot matches, preventing same-school
    # IGAs passed 3 months apart like Manierre ES Apr vs Jul 2022 from cross-linking).
    # Private RDA adjacent-lot matches (+-12 house numbers) require compatible TIF and +-180d window.
    if_else(
      spending_channel == "public_iga",
      if_else(
        addr_match_type == "adjacent_address_overlap",
        tif_ok & !is.na(days_portal_to_elms_act) & abs(days_portal_to_elms_act) <= 60L,
        is.na(days_portal_to_elms_act) | abs(days_portal_to_elms_act) <= 60L
      ),
      if_else(
        addr_match_type == "adjacent_address_overlap",
        tif_ok & !is.na(days_portal_to_elms_act) & abs(days_portal_to_elms_act) <= 180L,
        is.na(days_portal_to_elms_act) |
          abs(days_portal_to_elms_act) <= 60L |
          (days_portal_to_elms_act >= -400L & days_portal_to_elms_act <= 550L & (addr_tok_ov >= 1L | tif_ok)) |
          (is_rda_amendment %in% TRUE & days_portal_to_elms_act >= 30L)
      )
    )
  ) |>
  select(-elms_act_dt, -portal_ref_dt, -days_portal_to_elms_act, -addr_tok_ov, -tif_ok, -addr_match_type, -portal_agency, -elms_agency, -tif_district)

# 5b. Link via exact Council approval/passage date (+-2d for clerk timestamp lag) + TIF OR entity token OR unique RDA
ord_dt_links <- portal_linkable |>
  mutate(portal_council_dt = coalesce(ordinance_date, cdc_date)) |>
  filter(!is.na(portal_council_dt)) |>
  select(portal_record_id, portal_source, spending_channel, portal_agency, tif_district, tif_district_norm,
    project_name, developer_entity, cdc_date, ordinance_date, coc_date, event_date, portal_council_dt) |>
  inner_join(
    select(elms_site_meta, matter_id, record_number, elms_channel = spending_channel, elms_agency,
      introduction_date, passed_date, final_action_date, is_rda_amendment, elms_tif_norm, elms_entity_text) |>
      mutate(
        elms_act_dt = coalesce(passed_date, final_action_date),
        elms_dt_lo = elms_act_dt - 2L,
        elms_dt_hi = elms_act_dt + 2L
      ) |>
      filter(!is.na(elms_act_dt)),
    by = join_by(between(portal_council_dt, elms_dt_lo, elms_dt_hi)),
    relationship = "many-to-many"
  ) |>
  filter(spending_channel == elms_channel, agencies_compatible(portal_agency, elms_agency)) |>
  mutate(
    same_tif = tif_districts_match(tif_district_norm, elms_tif_norm, elms_entity_text, a_raw = tif_district),
    exact_dt_tok_overlap = mapply(function(a, b) length(intersect(distinctive_tokens(a), distinctive_tokens(b))),
      paste(project_name, developer_entity), elms_entity_text),
    # Also check looser 4+ char entity overlap (e.g. "manor") strictly on exact same-day passage
    loose_exact_ov = mapply(function(a, b) {
      ta <- setdiff(unique(str_extract_all(tolower(coalesce(a, "")), "[a-z]{4,}")[[1]]),
        c("chicago", "redevelopment", "development", "agreement", "project", "phase", "limited", "partnership",
          "company", "corp", "corporation", "associates", "housing", "senior", "affordable", "apartments",
          "with", "from", "that", "this", "city", "multi", "family", "loan", "grant", "fund", "funds", "building"))
      tb <- unique(str_extract_all(tolower(coalesce(b, "")), "[a-z]{4,}")[[1]])
      length(intersect(ta, tb))
    }, paste(project_name, developer_entity), elms_entity_text),
    tif_compat = tif_districts_compatible(tif_district_norm, elms_tif_norm, elms_entity_text, a_raw = tif_district)
  ) |>
  group_by(portal_record_id) |>
  mutate(n_cands_on_date = n()) |>
  ungroup() |>
  filter(
    same_tif |
      exact_dt_tok_overlap >= 1L |
      (portal_council_dt == elms_act_dt & loose_exact_ov >= 1L & tif_compat)
  ) |>
  group_by(portal_record_id) |>
  filter(
    if (any(exact_dt_tok_overlap >= 1L)) {
      exact_dt_tok_overlap >= 1L
    } else if (any(same_tif)) {
      same_tif & sum(same_tif) == 1L
    } else {
      loose_exact_ov >= 1L & sum(loose_exact_ov >= 1L) == 1L
    }
  ) |>
  ungroup() |>
  mutate(
    days_cdc_to_elms_intro = as.integer(introduction_date - coalesce(ordinance_date, cdc_date)),
    days_elms_passed_to_coc = as.integer(coc_date - coalesce(passed_date, final_action_date)),
    link_method = if_else(same_tif, "exact_ordinance_date_and_tif", "exact_date_and_entity_token")
  ) |>
  select(-portal_council_dt, -elms_act_dt, -elms_dt_lo, -elms_dt_hi, -same_tif, -tif_compat, -exact_dt_tok_overlap, -loose_exact_ov, -n_cands_on_date, -portal_agency, -elms_agency, -tif_district)

# 5c. Link via distinctive entity tokens (>= 2 tokens, or 1 long distinctive token + same TIF within -30..+180d)
# OR exact single-project developer entity (strictly private_rda where that developer appears on only 1 Portal
# project, preventing repeat-developer cross-links like Chicago Neighborhood Initiatives or Park District).
p_toks <- lapply(paste(portal_linkable$project_name, portal_linkable$developer_entity), distinctive_tokens)
e_toks <- lapply(elms_site_meta$elms_entity_text, distinctive_tokens)
strip_legal_suffix <- function(x) {
  s <- tolower(coalesce(as.character(x), ""))
  # Strip boilerplate entity-group suffixes ("or related entity(ies)", "and affiliates", "et al.", "d/b/a ...")
  # so repeat developers like Hispanic Housing Development Corporation are never mistaken for unique single-project entities.
  s <- gsub("(?:,|\\s)+(?:and/?or|or|and)?\\s*(?:a\\s+)?(?:related|affiliated|designated)\\s+entit(?:y|ies)(?:\\s*\\(ies\\))?.*$", "", s, perl = TRUE)
  s <- gsub("(?:,|\\s)+(?:and\\s+)?affiliates?\\b.*$", "", s, perl = TRUE)
  s <- gsub("(?:,|\\s)+et\\s+al\\.?.*$", "", s, perl = TRUE)
  s <- gsub("(?:,|\\s)+d/?b/?a\\b.*$", "", s, perl = TRUE)
  s <- gsub("\\b(?:l\\.?l\\.?c\\.?|l\\.?p\\.?|inc\\.?|incorporated|corp\\.?|corporation|nfp|company|co\\.?|limited\\s+partnership)\\b", " ", s)
  str_squish(gsub("[^a-z0-9]+", " ", s))
}
p_dev_core <- strip_legal_suffix(portal_linkable$developer_entity)
# Count distinct projects per developer core within funded_rda_iga (ignoring econ_dev duplicates of the same project)
dev_counts <- portal_linkable |>
  filter(portal_source == "funded_rda_iga", spending_channel == "private_rda") |>
  mutate(dc = strip_legal_suffix(developer_entity)) |>
  filter(!is.na(dc), nchar(dc) >= 8L) |>
  count(dc, name = "n_dev_proj")
unique_dev_cores <- dev_counts$dc[dev_counts$n_dev_proj == 1L]
e_ent_norm <- str_squish(gsub("[^a-z0-9]+", " ", tolower(elms_site_meta$elms_entity_text)))
elms_act_dates <- coalesce(elms_site_meta$passed_date, elms_site_meta$final_action_date, elms_site_meta$introduction_date)

token_matches <- list()
for (i in seq_len(nrow(portal_linkable))) {
  p_ch <- portal_linkable$spending_channel[i]
  has_unique_dev <- (p_ch == "private_rda") && !is.na(p_dev_core[i]) && (p_dev_core[i] %in% unique_dev_cores)
  if (length(p_toks[[i]]) < 1L && !has_unique_dev) next
  p_dt <- coalesce(portal_linkable$ordinance_date[i], portal_linkable$cdc_date[i])
  p_tif <- portal_linkable$tif_district_norm[i]
  p_tif_raw <- portal_linkable$tif_district[i]
  p_ag <- portal_linkable$portal_agency[i]
  cand_idx <- which(
    elms_site_meta$spending_channel == p_ch &
      agencies_compatible(p_ag, elms_site_meta$elms_agency)
  )
  if (length(cand_idx) == 0L) next
  dd_signed <- if (!is.na(p_dt)) as.integer(elms_act_dates[cand_idx] - p_dt) else rep(NA_integer_, length(cand_idx))
  if (!is.na(p_dt)) {
    if (p_ch == "public_iga") {
      keep_dt <- !is.na(dd_signed) & abs(dd_signed) <= 60L
    } else {
      keep_dt <- !is.na(dd_signed) & (
        (dd_signed >= -400L & dd_signed <= 550L) |
          (elms_site_meta$is_rda_amendment[cand_idx] %in% TRUE & dd_signed >= 30L)
      )
    }
    cand_idx <- cand_idx[keep_dt]
    dd_signed <- dd_signed[keep_dt]
  }
  if (length(cand_idx) == 0L) next
  # Require compatible TIF district when both sides name one (comma-aware for multi-TIF projects)
  if (!is.na(p_tif)) {
    tif_ok <- tif_districts_compatible(
      rep(p_tif, length(cand_idx)),
      elms_site_meta$elms_tif_norm[cand_idx],
      elms_site_meta$elms_entity_text[cand_idx],
      a_raw = rep(p_tif_raw, length(cand_idx))
    )
    cand_idx <- cand_idx[tif_ok]
    dd_signed <- dd_signed[tif_ok]
  }
  if (length(cand_idx) == 0L) next
  overlaps <- vapply(cand_idx, function(j) length(intersect(p_toks[[i]], e_toks[[j]])), integer(1))
  same_tif_c <- if (!is.na(p_tif)) {
    tif_districts_match(
      rep(p_tif, length(cand_idx)),
      elms_site_meta$elms_tif_norm[cand_idx],
      elms_site_meta$elms_entity_text[cand_idx],
      a_raw = rep(p_tif_raw, length(cand_idx))
    )
  } else {
    rep(FALSE, length(cand_idx))
  }
  # 1 long distinctive token (>= 6 chars) + exact same TIF + tight CDC-to-Council window (-30..+180d)
  long_tok_hit <- (p_ch == "private_rda") & same_tif_c & !is.na(dd_signed) & dd_signed >= -30L & dd_signed <= 180L &
    vapply(cand_idx, function(j) any(nchar(intersect(p_toks[[i]], e_toks[[j]])) >= 6L), logical(1))
  # Unique single-project developer entity (non-amendments restricted to -400..+550d window)
  dev_exact <- if (has_unique_dev) {
    grepl(p_dev_core[i], e_ent_norm[cand_idx], fixed = TRUE) &
      (is.na(dd_signed) | (dd_signed >= -400L & dd_signed <= 550L) | (elms_site_meta$is_rda_amendment[cand_idx] %in% TRUE & dd_signed >= 30L))
  } else {
    rep(FALSE, length(cand_idx))
  }
  hit_mask <- (overlaps >= 2L) | long_tok_hit | dev_exact
  hits <- cand_idx[hit_mask]
  if (length(hits) > 0L) {
    pos <- which(hit_mask)
    token_matches[[length(token_matches) + 1L]] <- tibble(
      portal_record_id = portal_linkable$portal_record_id[i],
      matter_id = elms_site_meta$matter_id[hits],
      entity_token_overlap = overlaps[pos],
      link_method = case_when(
        overlaps[pos] >= 2L ~ "tif_and_entity_tokens",
        long_tok_hit[pos] ~ "same_tif_and_distinctive_token",
        TRUE ~ "exact_unique_developer_entity"
      )
    )
  }
}

tok_links <- bind_rows(token_matches) |>
  inner_join(
    select(portal_linkable, portal_record_id, portal_source, spending_channel, tif_district_norm,
      project_name, developer_entity, cdc_date, ordinance_date, coc_date, event_date),
    by = "portal_record_id", relationship = "many-to-one"
  ) |>
  inner_join(
    select(elms_site_meta, matter_id, record_number, elms_channel = spending_channel,
      introduction_date, passed_date, final_action_date, is_rda_amendment, elms_tif_norm, elms_entity_text),
    by = "matter_id", relationship = "many-to-one"
  ) |>
  mutate(
    days_cdc_to_elms_intro = as.integer(introduction_date - coalesce(ordinance_date, cdc_date)),
    days_elms_passed_to_coc = as.integer(coc_date - coalesce(passed_date, final_action_date))
  )

# Combine all Portal <-> eLMS links, preferring address_segment_overlap > exact_ordinance_date_and_tif > tif_and_entity_tokens
tif_elms_portal_links <- bind_rows(
  mutate(addr_links, method_rank = 1L, entity_token_overlap = NA_integer_),
  mutate(ord_dt_links, method_rank = 2L, entity_token_overlap = NA_integer_),
  mutate(tok_links, method_rank = 3L)
) |>
  arrange(portal_record_id, matter_id, method_rank) |>
  group_by(portal_record_id, matter_id) |>
  summarise(
    portal_source = first(portal_source),
    spending_channel = first(spending_channel),
    record_number = first(record_number),
    link_methods = paste(unique(link_method), collapse = ";"),
    primary_link_method = first(link_method),
    best_rank = min(method_rank),
    entity_token_overlap = if (all(is.na(entity_token_overlap))) NA_integer_ else as.integer(max(entity_token_overlap, na.rm = TRUE)),
    cdc_date = first(cdc_date),
    ordinance_date = first(ordinance_date),
    elms_introduction_date = first(introduction_date),
    elms_passed_date = first(coalesce(passed_date, final_action_date)),
    coc_date = first(coc_date),
    days_cdc_to_elms_intro = first(days_cdc_to_elms_intro),
    days_elms_passed_to_coc = first(days_elms_passed_to_coc),
    is_amendment_link = first(coalesce(is_rda_amendment, FALSE)),
    .groups = "drop"
  ) |>
  # If a project already has a Tier-1 address link for its original ordinance, drop lower-tier non-amendment noise
  group_by(portal_record_id) |>
  filter(
    is_amendment_link |
      best_rank == 1L |
      !any(!is_amendment_link & best_rank == 1L)
  ) |>
  ungroup() |>
  select(-best_rank) |>
  arrange(portal_record_id, elms_introduction_date, record_number)

SaveData(tif_elms_portal_links, c("portal_record_id", "matter_id"), "../output/tif_elms_portal_links.parquet")

# --- 5d. Link pre-2010 Portal Projects (mex4-ppfc) to Pre-2010 Council Journal Passages (1984-2010) ---
journals_raw <- arrow::read_parquet("../input/journal_tif_ordinances.parquet")
journal_passages <- journals_raw |>
  filter(
    legislative_stage == "committee_passage",
    spending_channel %in% c("private_rda", "public_iga", "sbif", "tif_admin_or_plan")
  ) |>
  mutate(
    j_tif_norm = coalesce(norm_tif_name(tif_district_name), extract_title_tif_name(title)),
    j_entity_text = paste(coalesce(developer_entity, ""), coalesce(title, "")),
    j_agency = if_else(spending_channel == "public_iga", extract_iga_agency(j_entity_text), NA_character_),
    j_addr_str = vapply(seq_len(n()), function(k) {
      arr <- property_addresses[[k]]
      if (is.null(arr) || length(arr) == 0L) NA_character_ else paste(arr, collapse = "; ")
    }, character(1))
  )

# Exclude routine Housing Committee city-owned land sales (no TIF dollars) when matching funded RDA/IGA projects
journal_funded_cands <- journal_passages |>
  filter(!(is_city_land_sale %in% TRUE))

portal_pre2010 <- portal_linkable |>
  filter(!is.na(event_date), event_date < as.Date("2010-12-01"))

# Tier 1: overlapping normalized Chicago address segments (plus adjacent-door +-12 numbers within +-60d)
p_pre_segs <- address_segments(portal_pre2010$portal_record_id, portal_pre2010$address_raw)
j_segs <- address_segments(journal_funded_cands$journal_item_id, journal_funded_cands$j_addr_str)

j_exact_addr <- overlapping_segments(p_pre_segs, j_segs, same_type = FALSE) |>
  mutate(addr_match_type = "address_segment_overlap")
j_near_addr <- nearby_segments(p_pre_segs, j_segs, pad = 12L) |>
  anti_join(j_exact_addr, by = c("id", "right_id")) |>
  mutate(addr_match_type = "adjacent_address_overlap")
j_same_day_addr <- nearby_segments(p_pre_segs, j_segs, pad = 24L) |>
  anti_join(j_exact_addr, by = c("id", "right_id")) |>
  anti_join(j_near_addr, by = c("id", "right_id")) |>
  mutate(addr_match_type = "exact_day_adjacent_address")

j_addr_links <- bind_rows(j_exact_addr, j_near_addr, j_same_day_addr) |>
  rename(portal_record_id = id, journal_item_id = right_id) |>
  inner_join(
    select(portal_pre2010, portal_record_id, portal_source, spending_channel, portal_agency,
      tif_district, tif_district_norm, project_name, developer_entity, event_date, cdc_date, coc_date),
    by = "portal_record_id", relationship = "many-to-one"
  ) |>
  inner_join(
    select(journal_funded_cands, journal_item_id, j_channel = spending_channel, j_agency, j_date = meeting_date,
      j_intro_date = matched_intro_date, j_lag = days_intro_to_passage, j_sub = is_substitute,
      j_amend = is_rda_amendment, j_yeas = yeas_count, j_nays = nays_count, j_rule14 = has_rule14_recusal,
      j_cap = stated_tif_cap, j_printed_pg = printed_page_start, j_title = title, j_tif_norm, j_entity_text),
    by = "journal_item_id", relationship = "many-to-one"
  ) |>
  mutate(
    days_portal_to_journal = as.integer(j_date - event_date),
    addr_tok_ov = mapply(function(a, b) length(intersect(distinctive_tokens(a), distinctive_tokens(b))),
      paste(project_name, developer_entity), j_entity_text),
    tif_ok = tif_districts_compatible(tif_district_norm, j_tif_norm, j_entity_text, a_raw = tif_district),
    link_method = addr_match_type,
    entity_token_overlap = addr_tok_ov,
    method_rank = 1L
  ) |>
  filter(
    # Require same channel (or exact-day passage on a TIF bond/note ordinance in tif_admin_or_plan)
    (spending_channel == j_channel | (j_channel == "tif_admin_or_plan" & abs(days_portal_to_journal) <= 7L)),
    agencies_compatible(portal_agency, j_agency),
    if_else(
      addr_match_type == "exact_day_adjacent_address",
      tif_ok & abs(days_portal_to_journal) <= 2L,
      if_else(
        addr_match_type == "adjacent_address_overlap",
        tif_ok & abs(days_portal_to_journal) <= 60L,
        if_else(
          spending_channel == "public_iga",
          abs(days_portal_to_journal) <= 60L,
          abs(days_portal_to_journal) <= 60L |
            (days_portal_to_journal >= -90L & days_portal_to_journal <= 450L & addr_tok_ov >= 1L) |
            (j_amend %in% TRUE & days_portal_to_journal >= 30L)
        )
      )
    )
  ) |>
  select(-addr_tok_ov, -tif_ok, -addr_match_type, -portal_agency, -j_agency, -j_entity_text, -j_tif_norm, -tif_district)

# Tier 2 & 3: date proximity (exact / +-45d) OR >= 2 distinctive non-street entity tokens within strict channel/agency/date guards
p_pre_toks <- lapply(paste(portal_pre2010$project_name, portal_pre2010$developer_entity), distinctive_tokens)
j_toks <- lapply(journal_funded_cands$j_entity_text, distinctive_tokens)

j_dt_tok_matches <- list()
for (i in seq_len(nrow(portal_pre2010))) {
  p_dt <- portal_pre2010$event_date[i]
  p_tif <- portal_pre2010$tif_district_norm[i]
  p_tif_raw <- portal_pre2010$tif_district[i]
  p_ch <- portal_pre2010$spending_channel[i]
  p_ag <- portal_pre2010$portal_agency[i]
  pt <- p_pre_toks[[i]]

  cands <- which(
    journal_funded_cands$spending_channel == p_ch &
      agencies_compatible(p_ag, journal_funded_cands$j_agency) &
      journal_funded_cands$meeting_date >= (p_dt - 90L) &
      (journal_funded_cands$meeting_date <= (p_dt + 365L) | journal_funded_cands$is_rda_amendment %in% TRUE)
  )
  if (length(cands) == 0L) next
  dd_signed <- as.integer(journal_funded_cands$meeting_date[cands] - p_dt)
  dd <- abs(dd_signed)
  ov <- if (length(pt) > 0L) {
    vapply(cands, function(j) length(intersect(pt, j_toks[[j]])), integer(1))
  } else {
    integer(length(cands))
  }
  same_tif <- tif_districts_match(
    rep(p_tif, length(cands)),
    journal_funded_cands$j_tif_norm[cands],
    journal_funded_cands$j_entity_text[cands],
    a_raw = rep(p_tif_raw, length(cands))
  )

  # Tier 2: exact passage date (+-2d) + unique same-TIF OR <= 45d window + distinctive token overlap
  tif_compat <- tif_districts_compatible(
    rep(p_tif, length(cands)),
    journal_funded_cands$j_tif_norm[cands],
    journal_funded_cands$j_entity_text[cands],
    a_raw = rep(p_tif_raw, length(cands))
  )
  unique_exact_tif <- (dd <= 2L & same_tif) & (sum(dd <= 2L & same_tif) == 1L)
  t2 <- (dd <= 45L & (ov >= 2L | (ov >= 1L & tif_compat))) | unique_exact_tif
  # Tier 3: strict >= 2 distinctive non-street tokens + TIF compatibility (when both sides name a TIF)
  if (p_ch == "public_iga") {
    t3 <- !t2 & tif_compat & ov >= 2L & dd <= 60L
  } else {
    t3 <- !t2 & tif_compat & ov >= 2L & (
      (dd_signed >= -90L & dd_signed <= 365L) |
        (journal_funded_cands$is_rda_amendment[cands] %in% TRUE & dd_signed >= 30L)
    )
  }

  hit_pos <- which(t2 | t3)
  if (length(hit_pos) > 0L) {
    hits <- cands[hit_pos]
    j_dt_tok_matches[[length(j_dt_tok_matches) + 1L]] <- tibble(
      portal_record_id = portal_pre2010$portal_record_id[i],
      journal_item_id = journal_funded_cands$journal_item_id[hits],
      entity_token_overlap = ov[hit_pos],
      link_method = if_else(t2[hit_pos], "date_window_and_tif_or_token", "tif_and_entity_tokens"),
      method_rank = if_else(t2[hit_pos], 2L, 3L)
    )
  }
}

j_tok_links <- bind_rows(j_dt_tok_matches) |>
  inner_join(
    select(portal_pre2010, portal_record_id, portal_source, spending_channel, tif_district_norm,
      project_name, developer_entity, event_date, cdc_date, coc_date),
    by = "portal_record_id", relationship = "many-to-one"
  ) |>
  inner_join(
    select(journal_funded_cands, journal_item_id, j_channel = spending_channel, j_date = meeting_date,
      j_intro_date = matched_intro_date, j_lag = days_intro_to_passage, j_sub = is_substitute,
      j_amend = is_rda_amendment, j_yeas = yeas_count, j_nays = nays_count, j_rule14 = has_rule14_recusal,
      j_cap = stated_tif_cap, j_printed_pg = printed_page_start, j_title = title),
    by = "journal_item_id", relationship = "many-to-one"
  ) |>
  mutate(days_portal_to_journal = as.integer(j_date - event_date))

tif_journal_portal_links <- bind_rows(j_addr_links, j_tok_links) |>
  arrange(portal_record_id, journal_item_id, method_rank) |>
  group_by(portal_record_id, journal_item_id) |>
  summarise(
    portal_source = first(portal_source),
    spending_channel = first(spending_channel),
    journal_channel = first(j_channel),
    link_methods = paste(unique(link_method), collapse = ";"),
    primary_link_method = first(link_method),
    best_rank = min(method_rank),
    entity_token_overlap = if (all(is.na(entity_token_overlap))) NA_integer_ else as.integer(max(entity_token_overlap, na.rm = TRUE)),
    portal_event_date = first(event_date),
    journal_meeting_date = first(j_date),
    journal_printed_page = first(j_printed_pg),
    days_portal_to_journal = first(days_portal_to_journal),
    journal_intro_date = first(j_intro_date),
    journal_days_intro_to_passage = first(j_lag),
    journal_is_substitute = first(j_sub),
    journal_is_rda_amendment = first(j_amend),
    journal_yeas_count = first(j_yeas),
    journal_nays_count = first(j_nays),
    journal_has_rule14_recusal = first(j_rule14),
    journal_stated_tif_cap = first(j_cap),
    .groups = "drop"
  ) |>
  group_by(portal_record_id) |>
  filter(
    journal_is_rda_amendment %in% TRUE |
      best_rank == 1L |
      !any(!(journal_is_rda_amendment %in% TRUE) & best_rank == 1L)
  ) |>
  ungroup() |>
  select(-best_rank) |>
  arrange(portal_record_id, journal_is_rda_amendment, abs(coalesce(days_portal_to_journal, 999999L)), journal_item_id)

cat(sprintf("Pre-2010 Portal <-> Journal links: %d links covering %d / %d pre-2010 mex4-ppfc projects (%.1f%%).\n",
  nrow(tif_journal_portal_links),
  n_distinct(tif_journal_portal_links$portal_record_id),
  nrow(portal_pre2010),
  100 * n_distinct(tif_journal_portal_links$portal_record_id) / max(1L, nrow(portal_pre2010))))

SaveData(tif_journal_portal_links, c("portal_record_id", "journal_item_id"), "../output/tif_journal_portal_links.parquet")

# --- 5e. Resolve post-2010 eLMS RDA Amendments citing pre-2010 parents -> exact Journal parent_journal_item_id ---
j_pass_toks <- lapply(journal_passages$j_entity_text, distinctive_tokens)

elms_pre2010_amends <- elms_parsed |>
  filter(is_rda_amendment, !is.na(parent_ordinance_date), parent_ordinance_date < as.Date("2010-12-01")) |>
  mutate(
    cited_start_page = suppressWarnings(as.integer(str_extract(coalesce(parent_journal_pages, ""), "^[0-9]{3,6}"))),
    elms_tif_norm = norm_tif_name(tif_district_name)
  )

parent_link_rows <- vector("list", nrow(elms_pre2010_amends))
for (i in seq_len(nrow(elms_pre2010_amends))) {
  erow <- elms_pre2010_amends[i, ]
  pdt <- erow$parent_ordinance_date
  cpg <- erow$cited_start_page
  etoks <- distinctive_tokens(paste(erow$developer_entity, erow$tif_district_name))
  etif <- erow$elms_tif_norm

  cands <- which(abs(as.integer(journal_passages$meeting_date - pdt)) <= 30L)
  best_idx <- NA_integer_
  best_method <- NA_character_

  if (length(cands) > 0L) {
    exact_dt <- cands[journal_passages$meeting_date[cands] == pdt]
    # Tier 1: exact passage date + cited Journal printed page range overlap
    if (length(exact_dt) > 0L && !is.na(cpg)) {
      pg_hits <- exact_dt[
        !is.na(journal_passages$printed_page_start[exact_dt]) &
          cpg >= (journal_passages$printed_page_start[exact_dt] - 5L) &
          cpg <= (coalesce(journal_passages$printed_page_end[exact_dt], journal_passages$printed_page_start[exact_dt] + 20L) + 10L)
      ]
      if (length(pg_hits) > 0L) {
        best_idx <- pg_hits[which.min(abs(journal_passages$printed_page_start[pg_hits] - cpg))]
        best_method <- "exact_date_and_printed_page"
      }
    }
    # Tier 2: exact passage date + entity token or TIF district match
    if (is.na(best_idx) && length(exact_dt) > 0L) {
      ov <- if (length(etoks) > 0L) vapply(exact_dt, function(j) length(intersect(etoks, j_pass_toks[[j]])), integer(1)) else integer(length(exact_dt))
      same_t <- !is.na(etif) & journal_passages$j_tif_norm[exact_dt] %in% etif
      is_rda <- journal_passages$spending_channel[exact_dt] == "private_rda"
      score <- ov * 10L + as.integer(same_t) * 5L + as.integer(is_rda) * 2L
      if (max(score) >= 5L) {
        best_idx <- exact_dt[which.max(score)]
        best_method <- "exact_date_and_entity_or_tif"
      }
    }
    # Tier 3: within +-30 days + >= 2 distinctive developer/TIF tokens
    if (is.na(best_idx) && length(etoks) > 0L) {
      ov <- vapply(cands, function(j) length(intersect(etoks, j_pass_toks[[j]])), integer(1))
      if (max(ov) >= 2L) {
        best_idx <- cands[which.max(ov)]
        best_method <- "date_30d_and_entity_tokens"
      }
    }
  }

  parent_link_rows[[i]] <- tibble(
    elms_matter_id = erow$matter_id,
    elms_record_number = erow$record_number,
    amendment_sequence = erow$amendment_sequence,
    elms_introduction_date = erow$introduction_date,
    elms_developer_entity = erow$developer_entity,
    cited_parent_date = pdt,
    cited_parent_journal_pages = erow$parent_journal_pages,
    parent_journal_item_id = if (!is.na(best_idx)) journal_passages$journal_item_id[best_idx] else NA_character_,
    parent_journal_date = if (!is.na(best_idx)) journal_passages$meeting_date[best_idx] else as.Date(NA),
    parent_printed_page_start = if (!is.na(best_idx)) journal_passages$printed_page_start[best_idx] else NA_integer_,
    parent_spending_channel = if (!is.na(best_idx)) journal_passages$spending_channel[best_idx] else NA_character_,
    parent_title = if (!is.na(best_idx)) journal_passages$title[best_idx] else NA_character_,
    parent_stated_tif_cap = if (!is.na(best_idx)) journal_passages$stated_tif_cap[best_idx] else NA_real_,
    parent_is_substitute = if (!is.na(best_idx)) journal_passages$is_substitute[best_idx] else NA,
    parent_yeas_count = if (!is.na(best_idx)) journal_passages$yeas_count[best_idx] else NA_integer_,
    parent_link_method = best_method,
    years_original_to_amendment = if (!is.na(best_idx) && !is.na(erow$introduction_date)) {
      as.numeric(erow$introduction_date - journal_passages$meeting_date[best_idx]) / 365.25
    } else {
      NA_real_
    }
  )
}

tif_elms_to_journal_parent_links <- bind_rows(parent_link_rows) |>
  arrange(cited_parent_date, elms_introduction_date)

cat(sprintf("Cross-era parent resolution: %d / %d post-2010 RDA amendments citing pre-2010 parents resolved to exact Journal parent_journal_item_id.\n",
  sum(!is.na(tif_elms_to_journal_parent_links$parent_journal_item_id)),
  nrow(tif_elms_to_journal_parent_links)))

SaveData(tif_elms_to_journal_parent_links, "elms_matter_id", "../output/tif_elms_to_journal_parent_links.parquet")

# --- 6. Link TIF Projects (Portal + eLMS RDAs) to Rezoning Filings (1990-2026) ---
rezoning_filings <- read_csv(
  "../input/rezoning_filings.csv",
  col_types = cols(
    id = col_character(), record_number = col_character(), application_number = col_character(),
    introduction_date = col_date(), outcome_date = col_date(), passed_date = col_date(),
    longitude = col_double(), latitude = col_double(), ward = col_integer(),
    planned_development = col_integer(), days_to_passage = col_integer(),
    form_dwelling_units = col_integer(), .default = col_character()
  )
)
rezoning_units <- read_csv("../input/rezoning_units.csv", show_col_types = FALSE) |>
  select(id = matter_id, pd_or_form_units = dwelling_units, units_source)
aro_answers <- read_csv("../input/aro_answers.csv", show_col_types = FALSE) |>
  select(id = matter_id, aro_answer)
alderman_strictness <- read_csv("../input/alderman_zoning_measures.csv", show_col_types = FALSE) |>
  select(alderman, alderman_stall_shrunk = stall_shrunk, alderman_delay_shrunk = delay_shrunk,
    alderman_downzoning_rate_shrunk = downzoning_rate_shrunk)

rezonings <- rezoning_filings |>
  left_join(rezoning_units, by = "id", relationship = "one-to-one") |>
  left_join(aro_answers, by = "id", relationship = "one-to-one") |>
  left_join(alderman_strictness, by = "alderman", relationship = "many-to-one") |>
  mutate(rezoning_dwelling_units = coalesce(pd_or_form_units, form_dwelling_units))

# 6a. Address-segment links (Portal parcel-level projects + eLMS parsed RDA ordinances <-> Rezoning filings)
rez_segs <- address_segments(rezonings$id, rezonings$address)

portal_site_for_rez <- portal_all |>
  filter(!is_district_level, portal_source %in% c("funded_rda_iga", "economic_development", "sbif")) |>
  transmute(
    tif_source = portal_source,
    tif_id = portal_record_id,
    tif_spending_channel = spending_channel,
    tif_event_date = event_date,
    tif_address = address_raw,
    latitude, longitude
  )

elms_rda_for_rez <- elms_parsed |>
  transmute(
    tif_source = "elms_rda",
    tif_id = matter_id,
    tif_spending_channel = "private_rda",
    tif_event_date = introduction_date,
    tif_address = vapply(property_addresses, function(a) if (length(a) == 0L) NA_character_ else paste(a, collapse = "; "), character(1)),
    latitude = NA_real_,
    longitude = NA_real_
  )

journal_rda_for_rez <- journal_passages |>
  filter(spending_channel == "private_rda", !is.na(j_addr_str)) |>
  transmute(
    tif_source = "journal_rda",
    tif_id = journal_item_id,
    tif_spending_channel = "private_rda",
    tif_event_date = meeting_date,
    tif_address = j_addr_str,
    latitude = NA_real_,
    longitude = NA_real_
  )

tif_sites_for_rez <- bind_rows(portal_site_for_rez, elms_rda_for_rez, journal_rda_for_rez)
tif_rez_segs <- address_segments(paste(tif_sites_for_rez$tif_source, tif_sites_for_rez$tif_id, sep = "||"), tif_sites_for_rez$tif_address)

rez_addr_links <- overlapping_segments(tif_rez_segs, rez_segs, same_type = FALSE) |>
  tidyr::separate_wider_delim(id, delim = "||", names = c("tif_source", "tif_id")) |>
  rename(rezoning_id = right_id) |>
  mutate(link_method = "address_segment_overlap", distance_m = NA_real_)

# 6b. Spatial proximity links (<= 50 meters in CRS 3435) for geocoded Portal projects <-> geocoded Rezonings
tif_geo <- portal_site_for_rez |>
  filter(is.finite(latitude), is.finite(longitude)) |>
  sf::st_as_sf(coords = c("longitude", "latitude"), crs = 4326) |>
  sf::st_transform(3435)
rez_geo <- rezonings |>
  filter(is.finite(latitude), is.finite(longitude)) |>
  select(rezoning_id = id, longitude, latitude) |>
  sf::st_as_sf(coords = c("longitude", "latitude"), crs = 4326) |>
  sf::st_transform(3435)

# 50 meters = 164.042 US survey feet in EPSG:3435
within_50m <- sf::st_is_within_distance(tif_geo, rez_geo, dist = 50 / 0.3048)
spatial_link_rows <- vector("list", nrow(tif_geo))
for (i in seq_len(nrow(tif_geo))) {
  hits <- within_50m[[i]]
  if (length(hits) == 0L) next
  dists_m <- as.numeric(sf::st_distance(tif_geo[i, ], rez_geo[hits, ])) * 0.3048
  spatial_link_rows[[i]] <- tibble(
    tif_source = tif_geo$tif_source[i],
    tif_id = tif_geo$tif_id[i],
    rezoning_id = rez_geo$rezoning_id[hits],
    link_method = "spatial_within_50m",
    distance_m = dists_m
  )
}
rez_spatial_links <- bind_rows(spatial_link_rows)

# Combine address + spatial links, deduplicate per (tif_source, tif_id, rezoning_id), enrich with rezoning metadata
tif_rezoning_links <- bind_rows(rez_addr_links, rez_spatial_links) |>
  group_by(tif_source, tif_id, rezoning_id) |>
  summarise(
    link_methods = paste(sort(unique(link_method)), collapse = ";"),
    distance_m = if (all(is.na(distance_m))) NA_real_ else min(distance_m, na.rm = TRUE),
    .groups = "drop"
  ) |>
  inner_join(
    select(tif_sites_for_rez, tif_source, tif_id, tif_spending_channel, tif_event_date),
    by = c("tif_source", "tif_id"), relationship = "many-to-one"
  ) |>
  inner_join(
    select(rezonings, rezoning_id = id, rezoning_source = source, rezoning_record_number = record_number,
      rezoning_filer = filer, rezoning_direction = direction, rezoning_outcome = outcome,
      rezoning_intro_date = introduction_date, rezoning_passed_date = passed_date,
      rezoning_days_to_passage = days_to_passage, rezoning_planned_development = planned_development,
      rezoning_dwelling_units, aro_answer, rezoning_ward = ward, rezoning_alderman = alderman,
      alderman_stall_shrunk, alderman_delay_shrunk, alderman_downzoning_rate_shrunk),
    by = "rezoning_id", relationship = "many-to-one"
  ) |>
  mutate(
    days_rezoning_intro_to_tif = as.integer(tif_event_date - rezoning_intro_date),
    days_rezoning_pass_to_tif = as.integer(tif_event_date - rezoning_passed_date),
    within_3yr_window = !is.na(days_rezoning_intro_to_tif) & abs(days_rezoning_intro_to_tif) <= 1095L,
    within_5yr_window = !is.na(days_rezoning_intro_to_tif) & abs(days_rezoning_intro_to_tif) <= 1825L
  ) |>
  arrange(tif_source, tif_id, abs(coalesce(days_rezoning_intro_to_tif, 999999L)), rezoning_id)

SaveData(tif_rezoning_links, c("tif_source", "tif_id", "rezoning_id"), "../output/tif_rezoning_links.parquet")

# --- 7. Attach best eLMS & Rezoning summary keys onto portal_tif_crosswalk.parquet ---
best_elms <- tif_elms_portal_links |>
  arrange(portal_record_id, is_amendment_link, abs(coalesce(days_cdc_to_elms_intro, 999999L))) |>
  group_by(portal_record_id) |>
  summarise(
    n_linked_elms_matters = n(),
    linked_elms_matter_id = first(matter_id),
    linked_elms_record_number = first(record_number),
    elms_link_method = first(primary_link_method),
    .groups = "drop"
  )

best_journal <- tif_journal_portal_links |>
  arrange(portal_record_id, journal_is_rda_amendment, abs(coalesce(days_portal_to_journal, 999999L))) |>
  group_by(portal_record_id) |>
  summarise(
    n_linked_journal_items = n(),
    linked_journal_item_id = first(journal_item_id),
    journal_link_method = first(primary_link_method),
    journal_days_intro_to_passage = first(journal_days_intro_to_passage),
    journal_is_substitute = first(journal_is_substitute),
    journal_yeas_count = first(journal_yeas_count),
    journal_rule14_recusal = first(journal_has_rule14_recusal),
    .groups = "drop"
  )

best_rez <- tif_rezoning_links |>
  filter(!(tif_source %in% c("elms_rda", "journal_rda"))) |>
  arrange(tif_id, desc(within_3yr_window), desc(within_5yr_window), abs(coalesce(days_rezoning_intro_to_tif, 999999L))) |>
  group_by(portal_record_id = tif_id) |>
  summarise(
    n_linked_rezonings_all = n(),
    n_linked_rezonings_3yr = sum(within_3yr_window, na.rm = TRUE),
    nearest_rezoning_id = first(rezoning_id),
    nearest_rezoning_link_method = first(link_methods),
    nearest_rezoning_days_diff = first(days_rezoning_intro_to_tif),
    .groups = "drop"
  )

portal_tif_crosswalk <- portal_all |>
  left_join(best_elms, by = "portal_record_id", relationship = "one-to-one") |>
  left_join(best_journal, by = "portal_record_id", relationship = "one-to-one") |>
  left_join(best_rez, by = "portal_record_id", relationship = "one-to-one") |>
  mutate(
    n_linked_elms_matters = coalesce(n_linked_elms_matters, 0L),
    n_linked_journal_items = coalesce(n_linked_journal_items, 0L),
    n_linked_rezonings_all = coalesce(n_linked_rezonings_all, 0L),
    n_linked_rezonings_3yr = coalesce(n_linked_rezonings_3yr, 0L)
  )

# --- 7b. Crosswalk economic_development (iekz-rtng) duplicates onto funded_rda_iga (mex4-ppfc) ---
# Most iekz-rtng rows duplicate a funded_rda_iga project; flagging duplicate_of_funded_rda_iga_id
# lets tif_project_timelines keep strictly 1 row per unique project while inheriting supplemental
# fields (ordinance_date, residential_units, missing COC dates, and eLMS links).
ed_rows <- portal_tif_crosswalk |> filter(portal_source == "economic_development")
rda_rows <- portal_tif_crosswalk |> filter(portal_source == "funded_rda_iga")

ed_segs <- address_segments(ed_rows$portal_record_id, ed_rows$address_raw)
rda_segs <- address_segments(rda_rows$portal_record_id, rda_rows$address_raw)
ed_rda_addr <- overlapping_segments(ed_segs, rda_segs, same_type = FALSE) |>
  rename(econ_id = id, rda_id = right_id)

ed_dup_match <- rep(NA_character_, nrow(ed_rows))
ed_dup_method <- rep(NA_character_, nrow(ed_rows))

for (i in seq_len(nrow(ed_rows))) {
  eid <- ed_rows$portal_record_id[i]
  e_elms <- ed_rows$linked_elms_record_number[i]
  e_tif <- ed_rows$tif_district_norm[i]
  e_dt <- ed_rows$event_date[i]
  e_amt <- ed_rows$approved_amount[i]
  e_coc <- ed_rows$coc_date[i]
  e_name_sq <- gsub("[^a-z0-9]", "", tolower(coalesce(ed_rows$project_name[i], "")))
  e_toks <- distinctive_tokens(paste(ed_rows$project_name[i], ed_rows$developer_entity[i]))

  # Tier 1: exact shared eLMS record number (prefer private_rda, non-amendment, highest token overlap)
  if (!is.na(e_elms)) {
    cands <- which(rda_rows$linked_elms_record_number %in% e_elms)
    if (length(cands) > 0L) {
      is_priv <- as.integer(rda_rows$spending_channel[cands] == "private_rda")
      not_am <- as.integer(!grepl("(?i)amendment", coalesce(rda_rows$project_name[cands], "")))
      tok_ov <- vapply(cands, function(j) length(intersect(e_toks, distinctive_tokens(paste(rda_rows$project_name[j], rda_rows$developer_entity[j])))), integer(1))
      dt_diff <- abs(coalesce(as.integer(rda_rows$event_date[cands] - e_dt), 9999L))
      ord <- order(-is_priv, -not_am, -tok_ov, dt_diff)
      ed_dup_match[i] <- rda_rows$portal_record_id[cands[ord[1]]]
      ed_dup_method[i] <- "shared_elms_record"
      next
    }
  }

  # Tier 2: overlapping normalized address segment + temporal/amount/COC corroboration
  addr_hits <- ed_rda_addr$rda_id[ed_rda_addr$econ_id == eid]
  if (length(addr_hits) > 0L) {
    cands <- which(rda_rows$portal_record_id %in% addr_hits)
    if (length(cands) > 0L) {
      dt_ok <- !is.na(e_dt) & !is.na(rda_rows$event_date[cands]) & abs(as.integer(rda_rows$event_date[cands] - e_dt)) <= 365L
      amt_ok <- !is.na(e_amt) & !is.na(rda_rows$approved_amount[cands]) & abs(rda_rows$approved_amount[cands] - e_amt) <= 10000
      coc_ok <- !is.na(e_coc) & !is.na(rda_rows$coc_date[cands]) & abs(as.integer(rda_rows$coc_date[cands] - e_coc)) <= 30L
      valid <- cands[dt_ok | amt_ok | coc_ok]
      if (length(valid) > 0L) {
        is_priv <- as.integer(rda_rows$spending_channel[valid] == "private_rda")
        dt_diff <- abs(coalesce(as.integer(rda_rows$event_date[valid] - e_dt), 9999L))
        ed_dup_match[i] <- rda_rows$portal_record_id[valid[order(-is_priv, dt_diff)[1]]]
        ed_dup_method[i] <- "address_segment_and_terms"
        next
      }
    }
  }

  # Tier 3: same TIF district + date within 30 days + entity/name match (e.g., North Point <-> Avenue O; Quad Communities)
  if (!is.na(e_tif) && !is.na(e_dt)) {
    cands <- which(
      rda_rows$tif_district_norm %in% e_tif &
        !is.na(rda_rows$event_date) &
        abs(as.integer(rda_rows$event_date - e_dt)) <= 30L
    )
    if (length(cands) > 0L) {
      hit <- vapply(cands, function(j) {
        r_sq <- gsub("[^a-z0-9]", "", tolower(paste(coalesce(rda_rows$project_name[j], ""), coalesce(rda_rows$developer_entity[j], ""))))
        tok_ov <- length(intersect(e_toks, distinctive_tokens(paste(rda_rows$project_name[j], rda_rows$developer_entity[j]))))
        (nchar(e_name_sq) >= 6L && grepl(e_name_sq, r_sq, fixed = TRUE)) || tok_ov >= 1L
      }, logical(1))
      if (any(hit)) {
        valid <- cands[hit]
        ed_dup_match[i] <- rda_rows$portal_record_id[valid[1]]
        ed_dup_method[i] <- "same_tif_date_and_entity"
      }
    }
  }
}

econ_to_rda_map <- tibble(
  portal_record_id = ed_rows$portal_record_id,
  duplicate_of_funded_rda_iga_id = ed_dup_match,
  econ_dedup_method = ed_dup_method
)
cat(sprintf(
  "Crosswalked economic_development (iekz-rtng): %d / %d matched to funded_rda_iga master (%d unique projects retained).\n",
  sum(!is.na(econ_to_rda_map$duplicate_of_funded_rda_iga_id)),
  nrow(econ_to_rda_map),
  sum(is.na(econ_to_rda_map$duplicate_of_funded_rda_iga_id))
))

portal_tif_crosswalk <- portal_tif_crosswalk |>
  left_join(select(econ_to_rda_map, portal_record_id, duplicate_of_funded_rda_iga_id),
    by = "portal_record_id", relationship = "one-to-one") |>
  arrange(portal_source, event_date, portal_record_id)

stopifnot(!anyDuplicated(portal_tif_crosswalk$portal_record_id))
cat(sprintf(
  "Built portal_tif_crosswalk: %d total rows (%d site-level, %d district-level).\n",
  nrow(portal_tif_crosswalk),
  sum(!portal_tif_crosswalk$is_district_level),
  sum(portal_tif_crosswalk$is_district_level)
))
print(count(portal_tif_crosswalk, portal_source, spending_channel))

SaveData(portal_tif_crosswalk, "portal_record_id", "../output/portal_tif_crosswalk.parquet")

# --- 8. Build tif_project_timelines.parquet (Proposed vs. Actual Project Timelines, 1984-2026) ---
# Combines every funded_rda_iga & economic_development project with:
#   - TIF Investment Committee (nm3d-wkdd) / TIF Request Review (39jp-wa43) proposal dates
#   - Legislative intro & passage dates from eLMS (2010-2026) or Council Journals (1984-2010, excluding Dec 2010 overlap)
#   - Full-agreement Section 3.01 scheduled commencement & completion dates / relative months + covenants
#   - Post-passage amendment count, deadline extensions, and revised completion dates
#   - Actual construction completion dates strictly from Portal COC dates (with Annual Report Active->Completed
#     payout closeout transitions kept in separate payout_closeout_* columns)
#   - True historical ward (1981-2023 maps), alderman (1983-2026), and aldermanic strictness measures
tic_raw <- read_csv("../input/tif_investment_committee_decisions.csv", col_types = cols(.default = col_character()), show_col_types = FALSE) |>
  transmute(
    proposal_source = "tif_investment_committee",
    prop_name = project,
    prop_tif_number = norm_tif_ref(coalesce(funding_tif_number, location_tif_number)),
    prop_tif_norm = norm_tif_name(coalesce(funding_tif, location_tif)),
    prop_addr = address,
    prop_date = parse_portal_date(tic_meeting_date),
    prop_decision = tic_decision
  )

trr_raw <- read_csv("../input/tif_request_review.csv", col_types = cols(.default = col_character()), show_col_types = FALSE) |>
  transmute(
    proposal_source = "tif_request_review",
    prop_name = title,
    prop_tif_number = norm_tif_ref(tif_dist_1_id),
    prop_tif_norm = norm_tif_name(tif_dist_1),
    prop_addr = project_address,
    prop_date = parse_portal_date(submitted_date),
    prop_decision = trr_status
  )

proposals_all <- bind_rows(tic_raw, trr_raw) |>
  filter(!is.na(prop_date)) |>
  mutate(prop_id = paste0("prop:", row_number()))

# Build strictly 1-row-per-project master table:
#   - All funded_rda_iga (mex4-ppfc) projects, enriched with supplemental fields from matched
#     economic_development (iekz-rtng) duplicates (ordinance_date, residential_units, missing COC, eLMS links)
#   - Plus ONLY genuinely unique economic_development projects absent from funded_rda_iga (is.na(duplicate_of_funded_rda_iga_id))
econ_enrich <- portal_tif_crosswalk |>
  filter(portal_source == "economic_development", !is.na(duplicate_of_funded_rda_iga_id)) |>
  rename(econ_src_id = portal_record_id) |>
  arrange(duplicate_of_funded_rda_iga_id, econ_src_id) |>
  group_by(portal_record_id = duplicate_of_funded_rda_iga_id) |>
  summarise(
    linked_econ_dev_id = first(econ_src_id),
    econ_ordinance_date = first(na.omit(ordinance_date)),
    econ_coc_date = first(na.omit(coc_date)),
    econ_residential_units = first(na.omit(residential_units)),
    econ_elms_rec = first(na.omit(linked_elms_record_number)),
    .groups = "drop"
  )

proj_base <- portal_tif_crosswalk |>
  filter(
    portal_source == "funded_rda_iga" |
      (portal_source == "economic_development" & is.na(duplicate_of_funded_rda_iga_id))
  ) |>
  left_join(econ_enrich, by = "portal_record_id", relationship = "one-to-one") |>
  mutate(
    ordinance_date = coalesce(ordinance_date, econ_ordinance_date),
    coc_date = if_else(is.na(coc_date_implausible_flag), coalesce(coc_date, econ_coc_date), coc_date),
    residential_units = coalesce(residential_units, econ_residential_units),
    linked_elms_record_number = coalesce(linked_elms_record_number, econ_elms_rec)
  ) |>
  select(-econ_ordinance_date, -econ_coc_date, -econ_residential_units, -econ_elms_rec)

prop_segs <- address_segments(proposals_all$prop_id, proposals_all$prop_addr)
proj_segs <- address_segments(proj_base$portal_record_id, proj_base$address_raw)
prop_addr_links <- overlapping_segments(proj_segs, prop_segs, same_type = FALSE) |>
  rename(portal_record_id = id, prop_id = right_id) |>
  inner_join(select(proj_base, portal_record_id, event_date), by = "portal_record_id", relationship = "many-to-one") |>
  inner_join(select(proposals_all, prop_id, proposal_source, prop_date, prop_decision), by = "prop_id", relationship = "many-to-one") |>
  mutate(days_prop_to_event = as.integer(event_date - prop_date)) |>
  filter(days_prop_to_event >= -90L, days_prop_to_event <= 1095L) |>
  arrange(portal_record_id, prop_date) |>
  group_by(portal_record_id) |>
  summarise(
    proposal_review_date = first(prop_date),
    proposal_review_source = first(proposal_source),
    proposal_review_decision = first(prop_decision),
    .groups = "drop"
  )

# Annual Report (2017-2025) payout closeout tracking -- kept strictly separate from construction COC dates!
# In 72uz-ikdv, transitioning from "Active Project" to "Completed Project" generally reflects final
# Pay-As-You-Go payout closeout (often 10-20 years after construction), NOT construction completion.
ar_proj_summary <- portal_tif_crosswalk |>
  filter(portal_source == "annual_report_project", !is.na(linked_portal_project_id)) |>
  group_by(portal_record_id = linked_portal_project_id) |>
  summarise(
    payout_years_observed_2017_2025 = n_distinct(report_year),
    payout_total_2017_2025 = sum(current_year_payments, na.rm = TRUE),
    payout_min_active_year = if (any(annual_report_status == "Active Project", na.rm = TRUE)) {
      min(report_year[annual_report_status == "Active Project"], na.rm = TRUE)
    } else {
      NA_integer_
    },
    payout_first_completed_year = if (any(annual_report_status == "Completed Project", na.rm = TRUE)) {
      min(report_year[annual_report_status == "Completed Project"], na.rm = TRUE)
    } else {
      NA_integer_
    },
    .groups = "drop"
  ) |>
  mutate(
    payout_closeout_transition_year = if_else(
      !is.na(payout_min_active_year) & !is.na(payout_first_completed_year) &
        payout_first_completed_year > payout_min_active_year,
      payout_first_completed_year,
      NA_integer_
    )
  )

# Aggregate linked eLMS original RDA + amendment schedule terms per unique master project
# (including eLMS links discovered via a matched economic_development duplicate, e.g. Method / BUILD).
# For projects linked only to an eLMS amendment (e.g. Pulaski Promenade O2014-4786 -> parent O2012-6602,
# Ramova Theater O2021-1651 -> parent O2020-1543, Montclare Avalon Park O2017-7404 -> parent Journal),
# also follow resolved parent_matter_id / parent_journal_item_id links back to the original ordinance's
# Section 3.01 schedule, and if neither original nor parent has a schedule, allow a same-day (+-30d)
# restated/authorizing amendment (e.g. Harper Court O2011-2615) with explicit provenance tagging.
elms_parent_sched <- elms_parsed |>
  filter(!is_rda_amendment) |>
  left_join(select(elms_matters, matter_id, pe_passed = passed_date, pe_final = final_action_date),
    by = "matter_id", relationship = "one-to-one") |>
  transmute(
    parent_matter_id = matter_id,
    pe_rec = record_number,
    pe_passed_date = coalesce(pe_passed, pe_final),
    pe_comm_dt = scheduled_commencement_date, pe_comm_mos = scheduled_commencement_months,
    pe_comp_dt = scheduled_completion_date, pe_comp_prec = scheduled_completion_date_precision,
    pe_comp_mos = scheduled_completion_months, pe_comp_anc = scheduled_completion_anchor,
    pe_multiphase = is_multiphase_schedule, pe_p1_done = phase1_already_completed,
    pe_comp_snip = scheduled_completion_snippet
  )

journal_parent_sched <- journals_raw |>
  filter(legislative_stage == "committee_passage", !(overlaps_elms_window %in% TRUE)) |>
  select(
    parent_journal_item_id = journal_item_id,
    pj_passed_date = meeting_date,
    pj_comm_dt = scheduled_commencement_date, pj_comm_mos = scheduled_commencement_months,
    pj_comp_dt = scheduled_completion_date, pj_comp_prec = scheduled_completion_date_precision,
    pj_comp_mos = scheduled_completion_months, pj_comp_anc = scheduled_completion_anchor,
    pj_multiphase = is_multiphase_schedule, pj_p1_done = phase1_already_completed,
    pj_comp_snip = scheduled_completion_snippet
  )

elms_links_dedup <- tif_elms_portal_links |>
  left_join(select(econ_to_rda_map, portal_record_id, duplicate_of_funded_rda_iga_id),
    by = "portal_record_id", relationship = "many-to-one") |>
  mutate(master_portal_id = coalesce(duplicate_of_funded_rda_iga_id, portal_record_id)) |>
  arrange(master_portal_id, matter_id, portal_source != "funded_rda_iga") |>
  distinct(master_portal_id, matter_id, .keep_all = TRUE)

elms_proj_terms <- elms_links_dedup |>
  left_join(
    select(elms_matters, matter_id, elms_is_substitute = is_substitute),
    by = "matter_id", relationship = "many-to-one"
  ) |>
  left_join(
    select(elms_parsed, matter_id, parent_matter_id,
      e_comm_dt = scheduled_commencement_date, e_comm_mos = scheduled_commencement_months,
      e_comp_dt = scheduled_completion_date, e_comp_prec = scheduled_completion_date_precision,
      e_comp_mos = scheduled_completion_months, e_comp_anc = scheduled_completion_anchor,
      e_multiphase = is_multiphase_schedule, e_p1_done = phase1_already_completed,
      e_comp_snip = scheduled_completion_snippet,
      e_cap = stated_tif_cap, e_budget = total_project_budget,
      e_jobs = jobs_covenant_fte, e_aff = affordable_units_covenant,
      e_old_comp = old_completion_date, e_new_comp = new_completion_date,
      e_change_types = change_types),
    by = "matter_id", relationship = "many-to-one"
  ) |>
  left_join(elms_parent_sched, by = "parent_matter_id", relationship = "many-to-one") |>
  left_join(
    select(tif_elms_to_journal_parent_links, matter_id = elms_matter_id, parent_journal_item_id),
    by = "matter_id", relationship = "many-to-one"
  ) |>
  left_join(journal_parent_sched, by = "parent_journal_item_id", relationship = "many-to-one") |>
  mutate(
    is_sameday_restate = is_amendment_link & !is.na(elms_passed_date) & !is.na(coalesce(ordinance_date, cdc_date)) &
      abs(as.integer(elms_passed_date - coalesce(ordinance_date, cdc_date))) <= 30L
  ) |>
  arrange(master_portal_id, is_amendment_link, elms_introduction_date) |>
  group_by(portal_record_id = master_portal_id) |>
  summarise(
    elms_orig_rec = first(record_number[!is_amendment_link]),
    elms_orig_intro_date = first(elms_introduction_date[!is_amendment_link]),
    elms_orig_passed_date = first(elms_passed_date[!is_amendment_link]),
    elms_orig_is_sub = first(elms_is_substitute[!is_amendment_link]),
    elms_sched_comm_dt = first(na.omit(e_comm_dt[!is_amendment_link])),
    elms_sched_comm_mos = first(na.omit(e_comm_mos[!is_amendment_link])),
    elms_sched_comp_dt = first(na.omit(e_comp_dt[!is_amendment_link])),
    elms_sched_comp_prec = first(na.omit(e_comp_prec[!is_amendment_link])),
    elms_sched_comp_mos = first(na.omit(e_comp_mos[!is_amendment_link])),
    elms_sched_comp_anc = first(na.omit(e_comp_anc[!is_amendment_link])),
    elms_multiphase = any(e_multiphase[!is_amendment_link] %in% TRUE),
    elms_p1_done = any(e_p1_done[!is_amendment_link] %in% TRUE),
    elms_sched_snip = first(na.omit(e_comp_snip[!is_amendment_link])),
    # Parent-ordinance & same-day restatement fallbacks when only an amendment linked directly
    par_elms_rec = first(na.omit(pe_rec[!is.na(pe_comp_dt) | !is.na(pe_comp_mos)])),
    par_elms_passed_date = first(na.omit(pe_passed_date[!is.na(pe_comp_dt) | !is.na(pe_comp_mos)])),
    par_elms_comm_dt = first(na.omit(pe_comm_dt)),
    par_elms_comm_mos = first(na.omit(pe_comm_mos)),
    par_elms_comp_dt = first(na.omit(pe_comp_dt)),
    par_elms_comp_prec = first(na.omit(pe_comp_prec)),
    par_elms_comp_mos = first(na.omit(pe_comp_mos)),
    par_elms_comp_anc = first(na.omit(pe_comp_anc)),
    par_elms_multiphase = any(pe_multiphase %in% TRUE),
    par_elms_p1_done = any(pe_p1_done %in% TRUE),
    par_elms_snip = first(na.omit(pe_comp_snip)),
    par_j_id = first(na.omit(parent_journal_item_id[!is.na(pj_comp_dt) | !is.na(pj_comp_mos)])),
    par_j_passed_date = first(na.omit(pj_passed_date[!is.na(pj_comp_dt) | !is.na(pj_comp_mos)])),
    par_j_comm_dt = first(na.omit(pj_comm_dt)),
    par_j_comm_mos = first(na.omit(pj_comm_mos)),
    par_j_comp_dt = first(na.omit(pj_comp_dt)),
    par_j_comp_prec = first(na.omit(pj_comp_prec)),
    par_j_comp_mos = first(na.omit(pj_comp_mos)),
    par_j_comp_anc = first(na.omit(pj_comp_anc)),
    par_j_multiphase = any(pj_multiphase %in% TRUE),
    par_j_p1_done = any(pj_p1_done %in% TRUE),
    par_j_snip = first(na.omit(pj_comp_snip)),
    rest_rec = first(na.omit(record_number[is_sameday_restate & (!is.na(e_comp_dt) | !is.na(e_comp_mos))])),
    rest_comm_dt = first(na.omit(e_comm_dt[is_sameday_restate])),
    rest_comm_mos = first(na.omit(e_comm_mos[is_sameday_restate])),
    rest_comp_dt = first(na.omit(e_comp_dt[is_sameday_restate])),
    rest_comp_prec = first(na.omit(e_comp_prec[is_sameday_restate])),
    rest_comp_mos = first(na.omit(e_comp_mos[is_sameday_restate])),
    rest_comp_anc = first(na.omit(e_comp_anc[is_sameday_restate])),
    rest_multiphase = any(e_multiphase[is_sameday_restate] %in% TRUE),
    rest_p1_done = any(e_p1_done[is_sameday_restate] %in% TRUE),
    rest_snip = first(na.omit(e_comp_snip[is_sameday_restate])),
    elms_stated_cap = first(na.omit(e_cap[!is_amendment_link])),
    elms_budget = first(na.omit(e_budget)),
    elms_jobs_fte = first(na.omit(e_jobs)),
    elms_aff_units = first(na.omit(e_aff)),
    elms_n_amendments = sum(is_amendment_link, na.rm = TRUE),
    elms_has_deadline_ext = any(vapply(e_change_types, function(x) "deadline_extension" %in% x, logical(1))),
    elms_revised_comp_dt = if (any(!is.na(e_new_comp))) max(e_new_comp, na.rm = TRUE) else as.Date(NA),
    .groups = "drop"
  )

# Aggregate linked pre-2010 Journal original RDA + amendment schedule terms (strictly excluding >= 2010-12-01 overlap)
journal_proj_terms <- tif_journal_portal_links |>
  left_join(
    select(journals_raw, journal_item_id, overlaps_elms_window,
      j_comm_dt = scheduled_commencement_date, j_comm_mos = scheduled_commencement_months,
      j_comp_dt = scheduled_completion_date, j_comp_prec = scheduled_completion_date_precision,
      j_comp_mos = scheduled_completion_months, j_comp_anc = scheduled_completion_anchor,
      j_multiphase = is_multiphase_schedule, j_p1_done = phase1_already_completed,
      j_comp_snip = scheduled_completion_snippet,
      j_budget = total_project_budget, j_jobs = jobs_covenant_fte, j_aff = affordable_units_covenant,
      j_new_comp = new_completion_date, j_change_types = change_types),
    by = "journal_item_id", relationship = "many-to-one"
  ) |>
  filter(!(overlaps_elms_window %in% TRUE)) |>
  arrange(portal_record_id, journal_is_rda_amendment, journal_meeting_date) |>
  group_by(portal_record_id) |>
  summarise(
    j_orig_id = first(journal_item_id[!(journal_is_rda_amendment %in% TRUE)]),
    j_orig_intro_date = first(journal_intro_date[!(journal_is_rda_amendment %in% TRUE)]),
    j_orig_passed_date = first(journal_meeting_date[!(journal_is_rda_amendment %in% TRUE)]),
    j_orig_is_sub = first(journal_is_substitute[!(journal_is_rda_amendment %in% TRUE)]),
    j_sched_comm_dt = first(na.omit(j_comm_dt[!(journal_is_rda_amendment %in% TRUE)])),
    j_sched_comm_mos = first(na.omit(j_comm_mos[!(journal_is_rda_amendment %in% TRUE)])),
    j_sched_comp_dt = first(na.omit(j_comp_dt[!(journal_is_rda_amendment %in% TRUE)])),
    j_sched_comp_prec = first(na.omit(j_comp_prec[!(journal_is_rda_amendment %in% TRUE)])),
    j_sched_comp_mos = first(na.omit(j_comp_mos[!(journal_is_rda_amendment %in% TRUE)])),
    j_sched_comp_anc = first(na.omit(j_comp_anc[!(journal_is_rda_amendment %in% TRUE)])),
    j_multiphase = any(j_multiphase[!(journal_is_rda_amendment %in% TRUE)] %in% TRUE),
    j_p1_done = any(j_p1_done[!(journal_is_rda_amendment %in% TRUE)] %in% TRUE),
    j_sched_snip = first(na.omit(j_comp_snip[!(journal_is_rda_amendment %in% TRUE)])),
    j_stated_cap = first(na.omit(journal_stated_tif_cap[!(journal_is_rda_amendment %in% TRUE)])),
    j_budget = first(na.omit(j_budget)),
    j_jobs_fte = first(na.omit(j_jobs)),
    j_aff_units = first(na.omit(j_aff)),
    j_n_amendments = sum(journal_is_rda_amendment %in% TRUE, na.rm = TRUE),
    j_has_deadline_ext = any(vapply(j_change_types, function(x) "deadline_extension" %in% x, logical(1))),
    j_revised_comp_dt = if (any(!is.na(j_new_comp))) max(j_new_comp, na.rm = TRUE) else as.Date(NA),
    .groups = "drop"
  )

tif_project_timelines <- proj_base |>
  select(
    portal_record_id, portal_source, linked_econ_dev_id, spending_channel, era,
    tif_number, tif_district, tif_district_norm, project_name, developer_entity,
    event_date, cdc_date, ordinance_date, coc_date, coc_date_raw, coc_date_implausible_flag,
    address_raw, latitude, longitude, ward, map_year, ward_source, alderman,
    approved_amount, total_project_cost, affordable_units, residential_units,
    linked_elms_record_number, linked_journal_item_id, n_linked_rezonings_3yr
  ) |>
  left_join(prop_addr_links, by = "portal_record_id", relationship = "one-to-one") |>
  left_join(elms_proj_terms, by = "portal_record_id", relationship = "one-to-one") |>
  left_join(journal_proj_terms, by = "portal_record_id", relationship = "one-to-one") |>
  left_join(ar_proj_summary, by = "portal_record_id", relationship = "one-to-one") |>
  left_join(alderman_strictness, by = "alderman", relationship = "many-to-one") |>
  mutate(
    council_intro_date = coalesce(elms_orig_intro_date, j_orig_intro_date),
    council_passed_date = coalesce(elms_orig_passed_date, j_orig_passed_date, ordinance_date),
    days_intro_to_passage = as.integer(council_passed_date - council_intro_date),
    is_substitute = coalesce(elms_orig_is_sub, j_orig_is_sub),
    # Schedule priority hierarchy:
    #   1. Linked original eLMS RDA
    #   2. Linked original pre-2010 Journal RDA
    #   3. Resolved parent original eLMS RDA (followed from an eLMS amendment)
    #   4. Resolved parent original pre-2010 Journal RDA (followed from an eLMS amendment)
    #   5. Same-day (+-30d) restated/authorizing eLMS RDA (when Portal approval date IS the restatement)
    sched_tier = case_when(
      !is.na(elms_sched_comp_dt) | !is.na(elms_sched_comp_mos) ~ "elms_orig",
      !is.na(j_sched_comp_dt) | !is.na(j_sched_comp_mos) ~ "journal_orig",
      !is.na(par_elms_comp_dt) | !is.na(par_elms_comp_mos) ~ "parent_elms_orig",
      !is.na(par_j_comp_dt) | !is.na(par_j_comp_mos) ~ "parent_journal_orig",
      !is.na(rest_comp_dt) | !is.na(rest_comp_mos) ~ "sameday_restated_rda",
      TRUE ~ "none"
    ),
    scheduled_completion_legis_id = case_when(
      sched_tier == "elms_orig" ~ elms_orig_rec,
      sched_tier == "journal_orig" ~ j_orig_id,
      sched_tier == "parent_elms_orig" ~ par_elms_rec,
      sched_tier == "parent_journal_orig" ~ par_j_id,
      sched_tier == "sameday_restated_rda" ~ rest_rec,
      TRUE ~ NA_character_
    ),
    scheduled_commencement_date = case_when(
      sched_tier == "elms_orig" ~ elms_sched_comm_dt,
      sched_tier == "journal_orig" ~ j_sched_comm_dt,
      sched_tier == "parent_elms_orig" ~ par_elms_comm_dt,
      sched_tier == "parent_journal_orig" ~ par_j_comm_dt,
      sched_tier == "sameday_restated_rda" ~ rest_comm_dt,
      TRUE ~ coalesce(elms_sched_comm_dt, j_sched_comm_dt)
    ),
    scheduled_commencement_months = case_when(
      sched_tier == "elms_orig" ~ elms_sched_comm_mos,
      sched_tier == "journal_orig" ~ j_sched_comm_mos,
      sched_tier == "parent_elms_orig" ~ par_elms_comm_mos,
      sched_tier == "parent_journal_orig" ~ par_j_comm_mos,
      sched_tier == "sameday_restated_rda" ~ rest_comm_mos,
      TRUE ~ coalesce(elms_sched_comm_mos, j_sched_comm_mos)
    ),
    scheduled_completion_date = case_when(
      sched_tier == "elms_orig" ~ elms_sched_comp_dt,
      sched_tier == "journal_orig" ~ j_sched_comp_dt,
      sched_tier == "parent_elms_orig" ~ par_elms_comp_dt,
      sched_tier == "parent_journal_orig" ~ par_j_comp_dt,
      sched_tier == "sameday_restated_rda" ~ rest_comp_dt,
      TRUE ~ as.Date(NA)
    ),
    scheduled_completion_date_precision = case_when(
      sched_tier == "elms_orig" ~ elms_sched_comp_prec,
      sched_tier == "journal_orig" ~ j_sched_comp_prec,
      sched_tier == "parent_elms_orig" ~ par_elms_comp_prec,
      sched_tier == "parent_journal_orig" ~ par_j_comp_prec,
      sched_tier == "sameday_restated_rda" ~ rest_comp_prec,
      TRUE ~ NA_character_
    ),
    scheduled_completion_months = case_when(
      sched_tier == "elms_orig" ~ elms_sched_comp_mos,
      sched_tier == "journal_orig" ~ j_sched_comp_mos,
      sched_tier == "parent_elms_orig" ~ par_elms_comp_mos,
      sched_tier == "parent_journal_orig" ~ par_j_comp_mos,
      sched_tier == "sameday_restated_rda" ~ rest_comp_mos,
      TRUE ~ NA_integer_
    ),
    scheduled_completion_anchor = case_when(
      sched_tier == "elms_orig" ~ elms_sched_comp_anc,
      sched_tier == "journal_orig" ~ j_sched_comp_anc,
      sched_tier == "parent_elms_orig" ~ par_elms_comp_anc,
      sched_tier == "parent_journal_orig" ~ par_j_comp_anc,
      sched_tier == "sameday_restated_rda" ~ rest_comp_anc,
      TRUE ~ NA_character_
    ),
    is_multiphase_schedule = case_when(
      sched_tier == "elms_orig" ~ coalesce(elms_multiphase, FALSE),
      sched_tier == "journal_orig" ~ coalesce(j_multiphase, FALSE),
      sched_tier == "parent_elms_orig" ~ coalesce(par_elms_multiphase, FALSE),
      sched_tier == "parent_journal_orig" ~ coalesce(par_j_multiphase, FALSE),
      sched_tier == "sameday_restated_rda" ~ coalesce(rest_multiphase, FALSE),
      TRUE ~ FALSE
    ),
    phase1_already_completed = case_when(
      sched_tier == "elms_orig" ~ coalesce(elms_p1_done, FALSE),
      sched_tier == "journal_orig" ~ coalesce(j_p1_done, FALSE),
      sched_tier == "parent_elms_orig" ~ coalesce(par_elms_p1_done, FALSE),
      sched_tier == "parent_journal_orig" ~ coalesce(par_j_p1_done, FALSE),
      sched_tier == "sameday_restated_rda" ~ coalesce(rest_p1_done, FALSE),
      TRUE ~ FALSE
    ),
    scheduled_completion_snippet = case_when(
      sched_tier == "elms_orig" ~ elms_sched_snip,
      sched_tier == "journal_orig" ~ j_sched_snip,
      sched_tier == "parent_elms_orig" ~ par_elms_snip,
      sched_tier == "parent_journal_orig" ~ par_j_snip,
      sched_tier == "sameday_restated_rda" ~ rest_snip,
      TRUE ~ NA_character_
    ),
    # For relative horizons anchored to "commencement of construction":
    #   - If an explicit scheduled_commencement_date exists (e.g. O2023-899 Dec 31, 2023 + 22m), anchor directly to it;
    #   - Otherwise include the allowed commencement window (e.g. 6m after Closing to start + 24m to complete = 30m).
    # Never blindly add unanchored "other_relative" horizons to approval date.
    total_relative_months_from_closing = case_when(
      is.na(scheduled_completion_months) ~ NA_integer_,
      scheduled_completion_anchor == "other_relative" ~ NA_integer_,
      scheduled_completion_anchor == "commencement_of_construction" & !is.na(scheduled_commencement_date) ~
        as.integer(scheduled_completion_months),
      scheduled_completion_anchor == "commencement_of_construction" & !is.na(scheduled_commencement_months) ~
        as.integer(scheduled_commencement_months + scheduled_completion_months),
      TRUE ~ as.integer(scheduled_completion_months)
    ),
    sched_anchor_ref_date = case_when(
      sched_tier == "parent_elms_orig" ~ coalesce(par_elms_passed_date, council_passed_date, event_date),
      sched_tier == "parent_journal_orig" ~ coalesce(par_j_passed_date, council_passed_date, event_date),
      TRUE ~ coalesce(council_passed_date, event_date)
    ),
    implied_scheduled_completion_date = case_when(
      !is.na(scheduled_completion_date) ~ scheduled_completion_date,
      scheduled_completion_anchor == "commencement_of_construction" &
        !is.na(scheduled_commencement_date) & !is.na(scheduled_completion_months) ~
        scheduled_commencement_date + as.integer(round(scheduled_completion_months * 30.4375)),
      !is.na(total_relative_months_from_closing) & !is.na(sched_anchor_ref_date) ~
        sched_anchor_ref_date + as.integer(round(total_relative_months_from_closing * 30.4375)),
      TRUE ~ as.Date(NA)
    ),
    scheduled_completion_source = case_when(
      is.na(implied_scheduled_completion_date) ~ "none",
      sched_tier == "sameday_restated_rda" & !is.na(scheduled_completion_date) ~ "restated_rda_calendar_date",
      sched_tier == "sameday_restated_rda" ~ "restated_rda_relative_months",
      sched_tier %in% c("parent_elms_orig", "parent_journal_orig") & !is.na(scheduled_completion_date) ~ "parent_rda_calendar_date",
      sched_tier %in% c("parent_elms_orig", "parent_journal_orig") ~ "parent_rda_relative_months",
      !is.na(scheduled_completion_date) & scheduled_completion_date_precision == "month_end" ~ "explicit_rda_month_end",
      !is.na(scheduled_completion_date) ~ "explicit_rda_calendar_date",
      TRUE ~ "relative_months_from_approval"
    ),
    n_rda_amendments = coalesce(elms_n_amendments, 0L) + coalesce(j_n_amendments, 0L),
    has_deadline_extension = coalesce(elms_has_deadline_ext, FALSE) | coalesce(j_has_deadline_ext, FALSE),
    revised_completion_date = coalesce(elms_revised_comp_dt, j_revised_comp_dt),
    stated_tif_cap = coalesce(elms_stated_cap, j_stated_cap),
    rda_project_budget = coalesce(elms_budget, j_budget, total_project_cost),
    jobs_covenant_fte = coalesce(elms_jobs_fte, j_jobs_fte),
    affordable_units_covenant = coalesce(elms_aff_units, j_aff_units, affordable_units),
    # Flag retroactive contracts signed AFTER construction was already finished
    # (e.g. Miracle-Pepsi, Home Depot 87th/Dan Ryan, Trippe Manufacturing) and exclude from delay calculations.
    is_retroactive_pre_approval_completion = !is.na(implied_scheduled_completion_date) &
      !is.na(coalesce(council_passed_date, cdc_date)) &
      implied_scheduled_completion_date < coalesce(council_passed_date, cdc_date),
    # STRICT construction completion ONLY: Portal Certificate of Completion (coc_date),
    # never mixed with Annual Report payout-closeout transition years!
    actual_completion_date = coc_date,
    actual_completion_source = if_else(!is.na(coc_date), "portal_coc_date", "none"),
    delay_days_actual_vs_scheduled = if_else(
      is_retroactive_pre_approval_completion %in% TRUE,
      NA_integer_,
      as.integer(actual_completion_date - implied_scheduled_completion_date)
    ),
    delay_months_actual_vs_scheduled = round(delay_days_actual_vs_scheduled / 30.4375, 1),
    completed_on_time = if_else(!is.na(delay_days_actual_vs_scheduled), delay_days_actual_vs_scheduled <= 30L, NA),
    clean_single_phase_timeline = !is.na(delay_days_actual_vs_scheduled) &
      !(is_multiphase_schedule %in% TRUE) &
      !(phase1_already_completed %in% TRUE) &
      !(is_retroactive_pre_approval_completion %in% TRUE)
  ) |>
  select(
    portal_record_id, portal_source, linked_econ_dev_id, spending_channel, era,
    tif_number, tif_district, tif_district_norm, project_name, developer_entity,
    proposal_review_date, proposal_review_source, proposal_review_decision,
    cdc_date, council_intro_date, council_passed_date, days_intro_to_passage, is_substitute,
    scheduled_completion_legis_id,
    scheduled_commencement_date, scheduled_commencement_months,
    scheduled_completion_date, scheduled_completion_date_precision,
    scheduled_completion_months, scheduled_completion_anchor, total_relative_months_from_closing,
    implied_scheduled_completion_date, scheduled_completion_source,
    is_multiphase_schedule, phase1_already_completed, is_retroactive_pre_approval_completion,
    scheduled_completion_snippet,
    n_rda_amendments, has_deadline_extension, revised_completion_date,
    coc_date, coc_date_raw, coc_date_implausible_flag,
    actual_completion_date, actual_completion_source,
    delay_days_actual_vs_scheduled, delay_months_actual_vs_scheduled, completed_on_time,
    clean_single_phase_timeline,
    payout_years_observed_2017_2025, payout_total_2017_2025,
    payout_first_completed_year, payout_closeout_transition_year,
    address_raw, latitude, longitude, ward, map_year, ward_source, alderman,
    alderman_stall_shrunk, alderman_delay_shrunk, alderman_downzoning_rate_shrunk,
    approved_amount, stated_tif_cap, rda_project_budget,
    jobs_covenant_fte, affordable_units_covenant, residential_units,
    linked_elms_record_number, linked_journal_item_id, n_linked_rezonings_3yr
  ) |>
  arrange(coalesce(council_passed_date, cdc_date), portal_record_id)

cat(sprintf(
  "Built tif_project_timelines (1 row per unique project): %d projects (%d prospective sched, %d retroactive, %d valid Portal COC, %d BOTH, %d clean single-phase).\n",
  nrow(tif_project_timelines),
  sum(!is.na(tif_project_timelines$implied_scheduled_completion_date) & !(tif_project_timelines$is_retroactive_pre_approval_completion %in% TRUE)),
  sum(tif_project_timelines$is_retroactive_pre_approval_completion %in% TRUE),
  sum(!is.na(tif_project_timelines$actual_completion_date)),
  sum(!is.na(tif_project_timelines$delay_days_actual_vs_scheduled)),
  sum(tif_project_timelines$clean_single_phase_timeline, na.rm = TRUE)
))

SaveData(tif_project_timelines, "portal_record_id", "../output/tif_project_timelines.parquet")
