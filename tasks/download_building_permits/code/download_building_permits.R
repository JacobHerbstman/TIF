# setwd("tasks/download_building_permits/code")
# Fresh acquisition and cleaning of the full Chicago Building Permits dataset (ydr8-5enu, 2006-present)
# directly from the Chicago Data Portal. Verifies exact row count against Socrata count(*), cleans dates,
# reported costs, street addresses, 10-digit PINs, and contact roles (General Contractor, Owner, Architect),
# and writes ../output/chicago_building_permits.parquet + ../output/building_permits_download_manifest.csv.
socrata_base <- "https://data.cityofchicago.org"
dataset_id <- "ydr8-5enu"

source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")
source("../../shared/code/normalize_chicago_address.R")

fetch_text <- function(url) {
  httr2::request(url) |>
    httr2::req_timeout(120) |>
    httr2::req_retry(
      max_tries = 10,
      is_transient = function(resp) httr2::resp_status(resp) %in% c(429, 500, 502, 503, 504),
      backoff = function(attempt) 5 * attempt
    ) |>
    httr2::req_perform() |>
    httr2::resp_body_string()
}

count_url <- paste0(socrata_base, "/resource/", dataset_id, ".json?$select=count(*)%20as%20n")
expected_rows <- as.integer(jsonlite::fromJSON(fetch_text(count_url))$n[1])
stopifnot(is.finite(expected_rows), expected_rows > 500000L)
cat(sprintf("Socrata %s expected row count: %d\n", dataset_id, expected_rows))

bulk_url <- paste0(socrata_base, "/api/views/", dataset_id, "/rows.csv?accessType=DOWNLOAD")
tmp_csv <- "../temp/building_permits_raw.csv"
unlink(tmp_csv)

cat("Downloading full Chicago Building Permits CSV from Chicago Data Portal...\n")
httr2::request(bulk_url) |>
  httr2::req_timeout(900) |>
  httr2::req_retry(
    max_tries = 6,
    is_transient = function(resp) httr2::resp_status(resp) %in% c(429, 500, 502, 503, 504),
    backoff = function(attempt) 15 * attempt
  ) |>
  httr2::req_perform(path = tmp_csv)

stopifnot(file.exists(tmp_csv), file.size(tmp_csv) > 1e7)
raw_bytes <- as.numeric(file.size(tmp_csv))
raw_sha256 <- paste0(openssl::sha256(file(tmp_csv)), collapse = "")

raw <- data.table::fread(tmp_csv, colClasses = "character", showProgress = FALSE)
names(raw) <- janitor::make_clean_names(names(raw))
received_rows <- nrow(raw)
cat(sprintf("Downloaded %d rows (%.1f MB); expected %d.\n", received_rows, raw_bytes / 1e6, expected_rows))
stopifnot(received_rows == expected_rows)

# Helper to parse Chicago Data Portal dates (MM/DD/YYYY or YYYY-MM-DD[T...])
parse_portal_date <- function(x) {
  s <- trimws(as.character(x))
  s[s == ""] <- NA_character_
  out <- rep(as.Date(NA), length(s))
  iso_mask <- !is.na(s) & grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}", s)
  us_mask <- !is.na(s) & grepl("^[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}", s)
  if (any(iso_mask)) out[iso_mask] <- suppressWarnings(as.Date(substr(s[iso_mask], 1L, 10L), format = "%Y-%m-%d"))
  if (any(us_mask)) out[us_mask] <- suppressWarnings(as.Date(substr(s[us_mask], 1L, 10L), format = "%m/%d/%Y"))
  out
}

parse_num_clean <- function(x) {
  s <- gsub("[$, ]", "", trimws(as.character(x)))
  s[s == ""] <- NA_character_
  suppressWarnings(as.numeric(s))
}

# Build clean street address (handles either street_name already containing suffix or separate suffix col)
col_or_empty <- function(dt, nm) {
  if (nm %in% names(dt)) trimws(as.character(dt[[nm]])) else rep("", nrow(dt))
}
st_num <- col_or_empty(raw, "street_number")
st_dir <- col_or_empty(raw, "street_direction")
st_name <- col_or_empty(raw, "street_name")
st_suf <- col_or_empty(raw, "suffix")

# Avoid duplicating suffix if street_name already ends with suffix
has_suf_already <- nzchar(st_suf) & mapply(function(nm, sf) grepl(paste0("\\b", sf, "$"), nm, ignore.case = TRUE), st_name, st_suf)
addr_raw <- trimws(gsub("\\s+", " ", paste(st_num, st_dir, st_name, ifelse(has_suf_already, "", st_suf))))
addr_raw[addr_raw == ""] <- NA_character_
addr_norm <- normalize_address(addr_raw)

# Combine PINs across pin_list and/or pin1..pin10 columns (standardize to 10-digit parcel PINs)
pin_cols <- intersect(c("pin_list", paste0("pin", 1:10)), names(raw))
if (length(pin_cols) == 1L) {
  pin_raw <- trimws(as.character(raw[[pin_cols]]))
} else if (length(pin_cols) > 1L) {
  pin_raw <- do.call(paste, c(lapply(pin_cols, function(c) trimws(as.character(raw[[c]]))), sep = " "))
} else {
  pin_raw <- rep(NA_character_, nrow(raw))
}
pin_raw[trimws(pin_raw) == ""] <- NA_character_

# Extract key contact roles cleanly across all 15 contact slots (contact_1..contact_15)
n_rows <- nrow(raw)
gc_name <- rep(NA_character_, n_rows)
owner_name <- rep(NA_character_, n_rows)
architect_name <- rep(NA_character_, n_rows)
n_contacts <- integer(n_rows)

for (k in 1:15) {
  t_col <- paste0("contact_", k, "_type")
  n_col <- paste0("contact_", k, "_name")
  if (!(t_col %in% names(raw) && n_col %in% names(raw))) next
  tp <- toupper(trimws(as.character(raw[[t_col]])))
  nm <- trimws(as.character(raw[[n_col]]))
  nm[nm == "" | nm == "NONE" | nm == "N/A"] <- NA_character_
  present <- !is.na(nm)
  n_contacts <- n_contacts + as.integer(present)

  is_gc <- present & is.na(gc_name) & grepl("GENERAL\\s+CONTRACTOR", tp)
  if (any(is_gc)) gc_name[is_gc] <- nm[is_gc]

  is_own <- present & is.na(owner_name) & tp == "OWNER"
  if (any(is_own)) owner_name[is_own] <- nm[is_own]

  is_arch <- present & is.na(architect_name) & grepl("ARCHITECT", tp)
  if (any(is_arch)) architect_name[is_arch] <- nm[is_arch]
}

# Handle column name for permit number (permit vs permit_number)
permit_num_col <- intersect(c("permit", "permit_number", "permit_no"), names(raw))[1]
stopifnot(!is.na(permit_num_col), "id" %in% names(raw))

permits <- tibble(
  permit_id = trimws(as.character(raw$id)),
  permit_number = na_if(trimws(as.character(raw[[permit_num_col]])), ""),
  permit_type = na_if(trimws(as.character(raw$permit_type)), ""),
  review_type = na_if(col_or_empty(raw, "review_type"), ""),
  application_start_date = parse_portal_date(col_or_empty(raw, "application_start_date")),
  issue_date = parse_portal_date(col_or_empty(raw, "issue_date")),
  processing_time = suppressWarnings(as.integer(parse_num_clean(col_or_empty(raw, "processing_time")))),
  street_number = na_if(st_num, ""),
  street_direction = na_if(st_dir, ""),
  street_name = na_if(st_name, ""),
  address_raw = addr_raw,
  address_norm = addr_norm,
  work_description = na_if(col_or_empty(raw, "work_description"), ""),
  reported_cost = parse_num_clean(col_or_empty(raw, "reported_cost")),
  pin_list = pin_raw,
  ward = suppressWarnings(as.integer(parse_num_clean(col_or_empty(raw, "ward")))),
  community_area = suppressWarnings(as.integer(parse_num_clean(col_or_empty(raw, "community_area")))),
  latitude = parse_num_clean(col_or_empty(raw, "latitude")),
  longitude = parse_num_clean(col_or_empty(raw, "longitude")),
  general_contractor = gc_name,
  owner_contact = owner_name,
  architect = architect_name,
  n_contacts = n_contacts
) |>
  arrange(issue_date, permit_id)

stopifnot(nrow(permits) == expected_rows, !anyDuplicated(permits$permit_id))

cat(sprintf(
  "Cleaned %d building permits (%s to %s): %d with GC, %d with Owner, %d with Architect, %d geocoded.\n",
  nrow(permits),
  as.character(min(permits$issue_date, na.rm = TRUE)),
  as.character(max(permits$issue_date, na.rm = TRUE)),
  sum(!is.na(permits$general_contractor)),
  sum(!is.na(permits$owner_contact)),
  sum(!is.na(permits$architect)),
  sum(is.finite(permits$latitude) & is.finite(permits$longitude))
))

SaveData(permits, "permit_id", "../output/chicago_building_permits.parquet")
unlink(tmp_csv)

manifest <- tibble(
  dataset_id = dataset_id,
  url = bulk_url,
  expected_rows = expected_rows,
  received_rows = received_rows,
  min_issue_date = min(permits$issue_date, na.rm = TRUE),
  max_issue_date = max(permits$issue_date, na.rm = TRUE),
  raw_csv_bytes = raw_bytes,
  raw_csv_sha256 = raw_sha256,
  parquet_bytes = as.numeric(file.size("../output/chicago_building_permits.parquet")),
  retrieved_on = Sys.Date()
)
SaveData(manifest, "dataset_id", "../output/building_permits_download_manifest.csv")
