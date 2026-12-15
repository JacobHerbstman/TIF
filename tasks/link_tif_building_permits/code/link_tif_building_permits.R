# setwd("tasks/link_tif_building_permits/code")
# Links all 749 unique TIF projects to fresh 2006-present Chicago Building Permits (ydr8-5enu)
# using a transparent 3-tier matcher:
#   1. Exact 10-digit Cook County PIN overlap (from linked RDA PDF PINs <-> permit pin_list)
#   2. Street address-segment overlap (Portal address + linked RDA addresses <-> permit address)
#   3. Tight spatial proximity (<= 35m in EPSG:3435), used ONLY as a flagged fallback
# Produces project-permit links, a 1-row-per-project sanity-check panel, and descriptive audit tables.
source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")
source("../../shared/code/normalize_chicago_address.R")
source("../../shared/code/address_segments.R")

timelines <- arrow::read_parquet("../input/tif_project_timelines.parquet")
elms_links <- arrow::read_parquet("../input/tif_elms_portal_links.parquet")
elms_parsed <- arrow::read_parquet("../input/elms_tif_amendment_parsed.parquet")
permits <- arrow::read_parquet("../input/chicago_building_permits.parquet")

cat(sprintf("Loaded %d unique TIF projects and %d Chicago building permits.\n",
  nrow(timelines), nrow(permits)))

# --- 1. Assemble enriched site keys (addresses + 10-digit PINs) per TIF project ---
elms_site_keys <- elms_links |>
  filter(!is_amendment_link) |>
  inner_join(
    select(elms_parsed, matter_id, property_addresses, pins),
    by = "matter_id", relationship = "many-to-one"
  ) |>
  group_by(portal_record_id) |>
  summarise(
    elms_addresses = list(unique(unlist(property_addresses))),
    elms_pins_14 = list(unique(unlist(pins))),
    .groups = "drop"
  )

projects <- timelines |>
  left_join(elms_site_keys, by = "portal_record_id", relationship = "one-to-one") |>
  mutate(
    proj_anchor_date = coalesce(council_passed_date, cdc_date),
    in_permit_era_2006plus = !is.na(proj_anchor_date) & proj_anchor_date >= as.Date("2006-01-01"),
    # Window for attributing permits to this specific TIF project: [-3 yrs, max(+8 yrs, coc + 1 yr)]
    win_start = proj_anchor_date - 1095L,
    win_end = pmax(
      proj_anchor_date + 2922L,
      coalesce(coc_date + 365L, proj_anchor_date + 2922L),
      coalesce(revised_completion_date + 365L, proj_anchor_date + 2922L),
      na.rm = TRUE
    ),
    # Use the official Portal site address strictly whenever present; only fall back to parsed RDA PDF
    # addresses when Portal address_raw is missing (prevents law-firm/lender Loop office addresses in RDA
    # notice clauses from matching unrelated skyscraper tenant renovations).
    combined_addresses = mapply(function(p_addr, e_addrs) {
      if (!is.na(p_addr) && nzchar(trimws(p_addr))) return(p_addr)
      all_a <- unique(na.omit(unlist(e_addrs)))
      if (length(all_a) == 0L) NA_character_ else paste(all_a, collapse = "; ")
    }, address_raw, elms_addresses, SIMPLIFY = TRUE, USE.NAMES = FALSE)
  )

# --- 2. Tier 1: Exact 10-digit PIN matching (RDA PDF PINs <-> permit pin_list) ---
proj_pins <- projects |>
  select(portal_record_id, elms_pins_14) |>
  tidyr::unnest_longer(elms_pins_14, values_to = "pin_raw") |>
  filter(!is.na(pin_raw)) |>
  mutate(pin10 = substr(gsub("[^0-9]", "", pin_raw), 1L, 10L)) |>
  filter(nchar(pin10) == 10L, !grepl("^0+$", pin10)) |>
  distinct(portal_record_id, pin10)

# Cap projects with >200 parsed PINs (e.g., giant multi-block redevelopment plats) to avoid noisy matches
pin_counts <- count(proj_pins, portal_record_id, name = "n_proj_pins")
proj_pins <- proj_pins |>
  left_join(pin_counts, by = "portal_record_id", relationship = "many-to-one") |>
  filter(n_proj_pins <= 200L) |>
  select(portal_record_id, pin10)

tif_pin_set <- unique(proj_pins$pin10)
cat(sprintf("Extracted %d unique 10-digit parcel PINs across %d TIF projects.\n",
  length(tif_pin_set), n_distinct(proj_pins$portal_record_id)))

# Extract 10-digit tokens from permit pin_list (fast vectorized data.table pass)
permit_pin_dt <- data.table::data.table(
  permit_id = permits$permit_id,
  pin_list = permits$pin_list
)[!is.na(pin_list) & nzchar(pin_list)]

# Split pipe/comma/space-delimited PINs, normalize to 10 digits, filter to TIF PINs immediately
pin_tokens <- strsplit(gsub("[^0-9]+", " ", permit_pin_dt$pin_list), " ")
pin_lens <- lengths(pin_tokens)
permit_pins_expanded <- data.table::data.table(
  permit_id = rep(permit_pin_dt$permit_id, pin_lens),
  pin_tok = unlist(pin_tokens, use.names = FALSE)
)[nchar(pin_tok) >= 10L]
permit_pins_expanded[, pin10 := substr(pin_tok, 1L, 10L)]
permit_pins_matched <- unique(permit_pins_expanded[pin10 %in% tif_pin_set, .(permit_id, pin10)])

tier1_links <- as_tibble(permit_pins_matched) |>
  inner_join(proj_pins, by = "pin10", relationship = "many-to-many") |>
  distinct(portal_record_id, permit_id) |>
  mutate(match_tier = "pin_exact", distance_m = NA_real_)

cat(sprintf("Tier 1 (pin_exact): %d candidate project-permit pairs across %d projects.\n",
  nrow(tier1_links), n_distinct(tier1_links$portal_record_id)))

# --- 3. Tier 2: Street address-segment overlap (Portal + RDA addresses <-> Permits) ---
proj_segs <- address_segments(projects$portal_record_id, projects$combined_addresses) |>
  filter(!(low == 121L & grepl("^LA ?SALLE", street)))
tif_street_keys <- unique(str_remove_all(proj_segs$street, " "))

# Pre-filter unique permit addresses to streets appearing in TIF projects for fast exact segment matching
perm_unique_addr <- permits |>
  filter(!is.na(address_norm)) |>
  distinct(address_norm)

perm_segs_all <- address_segments(perm_unique_addr$address_norm, perm_unique_addr$address_norm) |>
  mutate(street_key = str_remove_all(street, " ")) |>
  filter(street_key %in% tif_street_keys) |>
  select(-street_key)

addr_overlap_pairs <- overlapping_segments(proj_segs, perm_segs_all, same_type = FALSE) |>
  rename(portal_record_id = id, address_norm = right_id)

tier2_links <- addr_overlap_pairs |>
  inner_join(
    select(permits, permit_id, address_norm),
    by = "address_norm", relationship = "many-to-many"
  ) |>
  distinct(portal_record_id, permit_id) |>
  mutate(match_tier = "address_segment_overlap", distance_m = NA_real_)

cat(sprintf("Tier 2 (address_segment_overlap): %d candidate project-permit pairs across %d projects.\n",
  nrow(tier2_links), n_distinct(tier2_links$portal_record_id)))

# --- 4. Tier 3: Tight spatial fallback (<= 35m in EPSG:3435) ---
# Restrict to valid Chicago bounding box to avoid out-of-bounds coordinates turning into NaN/Inf in EPSG:3435.
in_chicago_bbox <- function(lat, lon) {
  is.finite(lat) & is.finite(lon) & lat >= 41.6 & lat <= 42.1 & lon >= -88.0 & lon <= -87.4
}

proj_geo <- projects |>
  filter(in_chicago_bbox(latitude, longitude)) |>
  select(portal_record_id, latitude, longitude) |>
  sf::st_as_sf(coords = c("longitude", "latitude"), crs = 4326) |>
  sf::st_transform(3435)

perm_geo_uniq <- permits |>
  filter(in_chicago_bbox(latitude, longitude)) |>
  mutate(lat_r = round(latitude, 5), lon_r = round(longitude, 5)) |>
  distinct(lat_r, lon_r, .keep_all = TRUE) |>
  select(lat_r, lon_r, latitude, longitude) |>
  mutate(coord_id = row_number())

perm_geo_sf <- perm_geo_uniq |>
  sf::st_as_sf(coords = c("longitude", "latitude"), crs = 4326) |>
  sf::st_transform(3435)

# 35 meters = 114.829 US survey feet in EPSG:3435
within_35m <- sf::st_is_within_distance(proj_geo, perm_geo_sf, dist = 35 / 0.3048)
spatial_rows <- vector("list", nrow(proj_geo))
for (i in seq_len(nrow(proj_geo))) {
  hits <- within_35m[[i]]
  if (length(hits) == 0L) next
  dists_m <- as.numeric(sf::st_distance(proj_geo[i, ], perm_geo_sf[hits, ])) * 0.3048
  ok <- is.finite(dists_m) & dists_m <= 35.5
  if (!any(ok)) next
  spatial_rows[[i]] <- tibble(
    portal_record_id = proj_geo$portal_record_id[i],
    coord_id = perm_geo_uniq$coord_id[hits[ok]],
    distance_m = round(dists_m[ok], 1)
  )
}
spatial_coord_hits <- bind_rows(spatial_rows)

perm_coord_map <- permits |>
  filter(in_chicago_bbox(latitude, longitude)) |>
  mutate(lat_r = round(latitude, 5), lon_r = round(longitude, 5)) |>
  inner_join(select(perm_geo_uniq, lat_r, lon_r, coord_id), by = c("lat_r", "lon_r"), relationship = "many-to-one") |>
  select(permit_id, coord_id)

tier3_links <- spatial_coord_hits |>
  inner_join(perm_coord_map, by = "coord_id", relationship = "many-to-many") |>
  group_by(portal_record_id, permit_id) |>
  summarise(
    distance_m = if (any(is.finite(distance_m))) min(distance_m[is.finite(distance_m)]) else NA_real_,
    .groups = "drop"
  ) |>
  mutate(match_tier = "spatial_within_35m_fallback")

cat(sprintf("Tier 3 (spatial_within_35m_fallback): %d candidate project-permit pairs across %d projects.\n",
  nrow(tier3_links), n_distinct(tier3_links$portal_record_id)))

# --- 5. Combine tiers, filter to project time window, and classify permit types ---
all_links_raw <- bind_rows(tier1_links, tier2_links, tier3_links) |>
  group_by(portal_record_id, permit_id) |>
  summarise(
    match_methods = paste(sort(unique(match_tier)), collapse = ";"),
    primary_match_tier = case_when(
      "pin_exact" %in% match_tier ~ "pin_exact",
      "address_segment_overlap" %in% match_tier ~ "address_segment_overlap",
      TRUE ~ "spatial_within_35m_fallback"
    ),
    is_strict_site_match = any(match_tier %in% c("pin_exact", "address_segment_overlap")),
    distance_m = if (any(is.finite(distance_m))) min(distance_m[is.finite(distance_m)]) else NA_real_,
    .groups = "drop"
  ) |>
  inner_join(
    select(projects, portal_record_id, spending_channel, era, tif_district, project_name,
      proj_anchor_date, council_passed_date, cdc_date, scheduled_commencement_date,
      scheduled_commencement_months, implied_scheduled_completion_date, coc_date,
      approved_amount, rda_project_budget, win_start, win_end),
    by = "portal_record_id", relationship = "many-to-one"
  ) |>
  inner_join(
    select(permits, permit_id, permit_number, permit_type, review_type,
      application_start_date, issue_date, processing_time, address_norm,
      work_description, reported_cost, general_contractor, owner_contact, architect),
    by = "permit_id", relationship = "many-to-one"
  ) |>
  mutate(
    permit_date = coalesce(issue_date, application_start_date),
    in_project_window = !is.na(permit_date) & !is.na(win_start) &
      permit_date >= win_start & permit_date <= win_end,
    # Guard against Chicago DOB placeholder/typo reported_cost entries ($999,999,999 / $6,666,666,666 / >= $1B)
    reported_cost_implausible = !is.na(reported_cost) & (reported_cost >= 1e9 | reported_cost == 999999999),
    reported_cost = if_else(reported_cost_implausible, NA_real_, reported_cost),
    # Classify major physical construction vs demolition vs minor/trade/sign permits
    pt_u = toupper(coalesce(permit_type, "")),
    min_reno_thresh = if_else(!is.na(approved_amount) & approved_amount < 500000, 25000, 100000),
    permit_category = case_when(
      grepl("NEW CONSTRUCTION", pt_u) ~ "new_construction",
      grepl("RENOVATION|ALTERATION", pt_u) & !is.na(reported_cost) & reported_cost >= min_reno_thresh ~ "major_renovation",
      grepl("WRECKING|DEMOLITION", pt_u) ~ "demolition",
      grepl("RENOVATION|ALTERATION", pt_u) ~ "minor_renovation",
      TRUE ~ "minor_or_trade"
    ),
    is_major_construction = permit_category %in% c("new_construction", "major_renovation"),
    days_issue_vs_council = as.integer(issue_date - council_passed_date),
    days_app_vs_council = as.integer(application_start_date - council_passed_date),
    days_issue_vs_coc = as.integer(issue_date - coc_date)
  ) |>
  filter(in_project_window) |>
  select(-pt_u, -min_reno_thresh, -win_start, -win_end) |>
  arrange(portal_record_id, issue_date, permit_id)

stopifnot(!anyDuplicated(all_links_raw[, c("portal_record_id", "permit_id")]))
cat(sprintf(
  "Retained %d in-window TIF project-permit links (%d strict PIN/address, %d spatial-only; %d major construction permits).\n",
  nrow(all_links_raw),
  sum(all_links_raw$is_strict_site_match),
  sum(!all_links_raw$is_strict_site_match),
  sum(all_links_raw$is_major_construction)
))
SaveData(all_links_raw, c("portal_record_id", "permit_id"), "../output/tif_building_permit_links.parquet")

# --- 6. Build 1-row-per-project Permit Sanity Check & Timing Panel (749 projects) ---
# For each project, prefer strict PIN/address matches whenever any exist; use spatial-only
# fallback ONLY when strict site matching finds zero major construction permits, and flag clearly.
first_dt_or_na <- function(x) if (all(is.na(x))) as.Date(NA) else min(x, na.rm = TRUE)
last_dt_or_na <- function(x) if (all(is.na(x))) as.Date(NA) else max(x, na.rm = TRUE)

summarize_permits <- function(df) {
  df |>
    group_by(portal_record_id) |>
    summarise(
      n_permits_all = n(),
      n_permits_strict = sum(is_strict_site_match),
      n_major_strict = sum(is_major_construction & is_strict_site_match),
      n_major_all = sum(is_major_construction),
      n_new_const_strict = sum(permit_category == "new_construction" & is_strict_site_match),
      n_new_const_all = sum(permit_category == "new_construction"),
      n_demo_all = sum(permit_category == "demolition"),
      # Decide whether this project's major-permit stats come from strict site match or spatial fallback
      permit_match_quality = case_when(
        n_major_strict > 0L ~ "strict_pin_or_address",
        n_major_all > 0L ~ "spatial_35m_fallback_only",
        n_permits_strict > 0L ~ "strict_minor_or_demo_only",
        n_permits_all > 0L ~ "spatial_minor_or_demo_only",
        TRUE ~ "no_permits_found"
      ),
      # Flag high-turnover multi-tenant towers (e.g. Willis Tower 233 S Wacker, 20 N Wacker) where many
      # unrelated tenant interior buildouts occur at the same street address.
      is_multitenant_renovation_site = n_major_strict >= 15L & n_new_const_strict == 0L,
      # Evaluate timing, cost, and GC on the best-quality major construction permits
      use_strict = n_major_strict > 0L,
      first_major_permit_app_date = first_dt_or_na(application_start_date[is_major_construction & (!use_strict | is_strict_site_match)]),
      first_major_permit_issue_date = first_dt_or_na(issue_date[is_major_construction & (!use_strict | is_strict_site_match)]),
      last_major_permit_issue_date = last_dt_or_na(issue_date[is_major_construction & (!use_strict | is_strict_site_match)]),
      # Primary (flagship) construction permit = highest reported_cost major permit (immune to small early site-prep/tenant permits)
      primary_major_permit_app_date = {
        idx <- which(is_major_construction & (!use_strict | is_strict_site_match))
        if (length(idx) == 0L) as.Date(NA) else application_start_date[idx[which.max(coalesce(reported_cost[idx], 0))]]
      },
      primary_major_permit_issue_date = {
        idx <- which(is_major_construction & (!use_strict | is_strict_site_match))
        if (length(idx) == 0L) as.Date(NA) else issue_date[idx[which.max(coalesce(reported_cost[idx], 0))]]
      },
      primary_major_permit_type = {
        idx <- which(is_major_construction & (!use_strict | is_strict_site_match))
        if (length(idx) == 0L) NA_character_ else permit_category[idx[which.max(coalesce(reported_cost[idx], 0))]]
      },
      first_any_permit_issue_date = first_dt_or_na(issue_date[!use_strict | is_strict_site_match]),
      total_major_permit_cost = sum(reported_cost[is_major_construction & (!use_strict | is_strict_site_match)], na.rm = TRUE),
      max_single_permit_cost = if (any(is_major_construction & (!use_strict | is_strict_site_match) & !is.na(reported_cost))) {
        max(reported_cost[is_major_construction & (!use_strict | is_strict_site_match)], na.rm = TRUE)
      } else {
        NA_real_
      },
      # Highest-cost major permit General Contractor, Architect, and Owner
      permit_general_contractor = {
        idx <- which(is_major_construction & (!use_strict | is_strict_site_match) & !is.na(general_contractor))
        if (length(idx) == 0L) idx <- which((!use_strict | is_strict_site_match) & !is.na(general_contractor))
        if (length(idx) == 0L) NA_character_ else general_contractor[idx[which.max(coalesce(reported_cost[idx], 0))]]
      },
      permit_gc_all = {
        gcs <- unique(na.omit(general_contractor[is_major_construction & (!use_strict | is_strict_site_match)]))
        if (length(gcs) == 0L) NA_character_ else paste(head(gcs, 5L), collapse = "; ")
      },
      permit_architect = {
        idx <- which(is_major_construction & (!use_strict | is_strict_site_match) & !is.na(architect))
        if (length(idx) == 0L) NA_character_ else architect[idx[which.max(coalesce(reported_cost[idx], 0))]]
      },
      permit_owner_contact = {
        idx <- which(is_major_construction & (!use_strict | is_strict_site_match) & !is.na(owner_contact))
        if (length(idx) == 0L) NA_character_ else owner_contact[idx[which.max(coalesce(reported_cost[idx], 0))]]
      },
      .groups = "drop"
    ) |>
    select(-use_strict)
}

proj_perm_summary <- summarize_permits(all_links_raw)

today_dt <- Sys.Date()
tif_project_permit_sanity <- projects |>
  left_join(proj_perm_summary, by = "portal_record_id", relationship = "one-to-one") |>
  mutate(
    n_permits_all = coalesce(n_permits_all, 0L),
    n_permits_strict = coalesce(n_permits_strict, 0L),
    n_major_strict = coalesce(n_major_strict, 0L),
    n_major_all = coalesce(n_major_all, 0L),
    n_new_const_strict = coalesce(n_new_const_strict, 0L),
    n_new_const_all = coalesce(n_new_const_all, 0L),
    n_demo_all = coalesce(n_demo_all, 0L),
    permit_match_quality = coalesce(permit_match_quality, "no_permits_found"),
    is_multitenant_renovation_site = coalesce(is_multitenant_renovation_site, FALSE),
    has_major_permit_strict = n_major_strict > 0L,
    has_major_permit_any = n_major_all > 0L,
    # Implied scheduled commencement date (explicit date or months after Council approval)
    implied_sched_commencement_date = case_when(
      !is.na(scheduled_commencement_date) ~ scheduled_commencement_date,
      !is.na(scheduled_commencement_months) & !is.na(council_passed_date) ~
        council_passed_date + as.integer(round(scheduled_commencement_months * 30.4375)),
      TRUE ~ as.Date(NA)
    ),
    days_council_to_first_major_permit = as.integer(first_major_permit_issue_date - council_passed_date),
    days_council_to_primary_major_permit = as.integer(primary_major_permit_issue_date - council_passed_date),
    days_council_to_first_permit_app = as.integer(first_major_permit_app_date - council_passed_date),
    days_council_to_primary_permit_app = as.integer(primary_major_permit_app_date - council_passed_date),
    pulled_major_permit_before_council = !is.na(days_council_to_first_major_permit) & days_council_to_first_major_permit < 0L,
    pulled_primary_permit_before_council = !is.na(days_council_to_primary_major_permit) & days_council_to_primary_major_permit < 0L,
    applied_permit_before_council = !is.na(days_council_to_first_permit_app) & days_council_to_first_permit_app < 0L,
    applied_primary_permit_before_council = !is.na(days_council_to_primary_permit_app) & days_council_to_primary_permit_app < 0L,
    days_start_vs_sched_commencement = as.integer(primary_major_permit_issue_date - implied_sched_commencement_date),
    started_late_vs_sched_commencement = !is.na(days_start_vs_sched_commencement) & days_start_vs_sched_commencement > 30L,
    # Decompose elapsed time into pre-construction wait vs physical construction duration (using flagship permit)
    physical_build_days_permit_to_coc = if_else(
      !is.na(coc_date) & !is.na(primary_major_permit_issue_date) & coc_date >= primary_major_permit_issue_date,
      as.integer(coc_date - primary_major_permit_issue_date),
      NA_integer_
    ),
    permit_cost_to_budget_ratio = if_else(
      has_major_permit_any & !is.na(rda_project_budget) & rda_project_budget > 0,
      round(total_major_permit_cost / rda_project_budget, 3),
      NA_real_
    ),
    # Sanity Check A: Missing-COC diagnosis for post-2006 private RDAs
    missing_coc_diagnosis = case_when(
      !in_permit_era_2006plus ~ "pre_2006_outside_permit_era",
      spending_channel != "private_rda" ~ "public_iga",
      !is.na(coc_date) ~ "has_portal_coc",
      (!is.na(implied_scheduled_completion_date) & implied_scheduled_completion_date > today_dt) |
        proj_anchor_date >= as.Date("2024-01-01") ~
        if_else(has_major_permit_any, "not_yet_due_active_permits", "not_yet_due_no_major_permit_yet"),
      has_major_permit_any & !is.na(payout_first_completed_year) ~ "no_coc_built_major_permits_and_ar_completed",
      has_major_permit_any ~ "no_coc_has_major_permits",
      !is.na(payout_first_completed_year) ~ "no_coc_ar_completed_no_major_permit_matched",
      n_permits_all > 0L ~ "no_coc_minor_or_demo_permits_only",
      TRUE ~ "no_coc_zero_permits_found"
    )
  ) |>
  select(
    portal_record_id, spending_channel, era, in_permit_era_2006plus,
    tif_district, project_name, developer_entity, ward, alderman,
    proj_anchor_date, council_passed_date, implied_sched_commencement_date,
    implied_scheduled_completion_date, coc_date, delay_months_actual_vs_scheduled,
    clean_single_phase_timeline, payout_first_completed_year, payout_total_2017_2025,
    approved_amount, rda_project_budget,
    permit_match_quality, is_multitenant_renovation_site,
    n_permits_all, n_permits_strict, n_major_strict, n_major_all,
    n_new_const_strict, n_new_const_all, n_demo_all,
    has_major_permit_strict, has_major_permit_any,
    first_major_permit_app_date, first_major_permit_issue_date, last_major_permit_issue_date,
    primary_major_permit_app_date, primary_major_permit_issue_date, primary_major_permit_type,
    first_any_permit_issue_date,
    days_council_to_first_major_permit, days_council_to_primary_major_permit,
    days_council_to_first_permit_app, days_council_to_primary_permit_app,
    pulled_major_permit_before_council, pulled_primary_permit_before_council,
    applied_permit_before_council, applied_primary_permit_before_council,
    days_start_vs_sched_commencement, started_late_vs_sched_commencement,
    physical_build_days_permit_to_coc,
    total_major_permit_cost, max_single_permit_cost, permit_cost_to_budget_ratio,
    permit_general_contractor, permit_gc_all, permit_architect, permit_owner_contact,
    missing_coc_diagnosis
  ) |>
  arrange(proj_anchor_date, portal_record_id)

stopifnot(nrow(tif_project_permit_sanity) == nrow(timelines), !anyDuplicated(tif_project_permit_sanity$portal_record_id))
SaveData(tif_project_permit_sanity, "portal_record_id", "../output/tif_project_permit_sanity.parquet")

# --- 7. Summary audit table of all Building Permit Sanity Checks ---
priv06 <- filter(tif_project_permit_sanity, spending_channel == "private_rda", in_permit_era_2006plus)
priv06_coc <- filter(priv06, !is.na(coc_date))
priv06_major_strict <- filter(priv06, has_major_permit_strict)
priv06_clean_site <- filter(priv06_major_strict, !is_multitenant_renovation_site)

desc_sanity <- bind_rows(
  priv06 |>
    count(category = missing_coc_diagnosis, name = "n_projects") |>
    mutate(
      section = "1_missing_coc_diagnosis_post2006_private_rda",
      share = round(n_projects / nrow(priv06), 4),
      median_metric = NA_real_,
      note = "Classification of all post-2006 private RDAs by Portal COC + Building Permits + Annual Report completion"
    ),
  tibble(
    section = "2_permit_calibration_and_timing",
    category = c(
      "known_coc_projects_with_any_major_permit",
      "known_coc_projects_with_strict_major_permit",
      "post2006_private_rda_with_strict_major_permit",
      "post2006_private_rda_with_any_major_permit",
      "post2006_private_rda_with_permit_gc",
      "clean_site_primary_permit_issued_BEFORE_council",
      "clean_site_primary_permit_applied_BEFORE_council",
      "clean_site_started_LATE_vs_sched_commencement",
      "clean_site_median_days_council_to_primary_permit",
      "clean_site_median_days_primary_permit_to_coc"
    ),
    n_projects = c(
      sum(priv06_coc$has_major_permit_any),
      sum(priv06_coc$has_major_permit_strict),
      nrow(priv06_major_strict),
      sum(priv06$has_major_permit_any),
      sum(!is.na(priv06$permit_general_contractor)),
      sum(priv06_clean_site$pulled_primary_permit_before_council, na.rm = TRUE),
      sum(priv06_clean_site$applied_primary_permit_before_council, na.rm = TRUE),
      sum(priv06_clean_site$started_late_vs_sched_commencement, na.rm = TRUE),
      sum(!is.na(priv06_clean_site$days_council_to_primary_major_permit)),
      sum(!is.na(priv06_clean_site$physical_build_days_permit_to_coc))
    ),
    share = round(c(
      mean(priv06_coc$has_major_permit_any),
      mean(priv06_coc$has_major_permit_strict),
      mean(priv06$has_major_permit_strict),
      mean(priv06$has_major_permit_any),
      mean(!is.na(priv06$permit_general_contractor)),
      mean(priv06_clean_site$pulled_primary_permit_before_council, na.rm = TRUE),
      mean(priv06_clean_site$applied_primary_permit_before_council, na.rm = TRUE),
      mean(priv06_clean_site$started_late_vs_sched_commencement, na.rm = TRUE),
      NA_real_,
      NA_real_
    ), 4),
    median_metric = c(
      rep(NA_real_, 8),
      median(priv06_clean_site$days_council_to_primary_major_permit, na.rm = TRUE),
      median(priv06_clean_site$physical_build_days_permit_to_coc, na.rm = TRUE)
    ),
    note = c(
      "Calibration benchmark: share of known-completed (Portal COC) post-2006 private RDAs matching major permit",
      "Calibration benchmark: strict PIN/address match only on known-completed deals",
      "All post-2006 private RDAs matching major permit via strict PIN/address (official Portal address + RDA PINs)",
      "All post-2006 private RDAs matching major permit (incl. 35m spatial fallback)",
      "Post-2006 private RDAs with a named General Contractor from Building Permits",
      "Non-multitenant strict-matched flagship permit ISSUED before Council passed TIF RDA",
      "Non-multitenant strict-matched flagship permit APPLIED FOR before Council passed TIF RDA",
      "Non-multitenant strict-matched flagship permit issued >30d after RDA scheduled commencement date",
      "Median days from Council RDA passage to flagship major construction permit (non-multitenant strict)",
      "Median physical build days from flagship major permit to Portal COC (non-multitenant strict)"
    )
  )
) |>
  select(section, category, n_projects, share, median_metric, note)

SaveData(desc_sanity, c("section", "category"), "../output/desc_permit_sanity_checks.csv")
print(desc_sanity, n = 30)
