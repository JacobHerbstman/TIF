# setwd("tasks/download_portal_tif_supplemental/code")
# Fresh acquisition of supplemental historical Chicago Data Portal (Socrata) TIF datasets:
#   - 1998-2014 TIF Funding Sources and Uses (pner-h2in; includes Distributions to Taxing Districts / sweeps)
#   - 2001-2014 TIF Balances by Fiscal Year (hz8p-ewk5)
#   - Inactive TIF District Boundaries (5eit-itsp)
#   - TIF Investment Committee Decisions - Historical (nm3d-wkdd)
#   - TIF Request Review (39jp-wa43)
#   - TIF Annual Report - Job and Increment Creation (vci7-3z5g)
#   - TIF Annual Report - New Redevelopment Agreements (8zuz-r9gs)
socrata_base <- "https://data.cityofchicago.org"

source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

datasets <- tribble(
  ~slug,                                  ~dataset_id, ~format,   ~description,
  "tif_funding_sources_uses_1998_2014",   "pner-h2in", "csv",     "TIF Funding Sources and Uses by TIF, Fiscal Year, and Type (1998-2014)",
  "tif_balances_2001_2014",               "hz8p-ewk5", "csv",     "TIF Balances by Fiscal Year (2001-2014)",
  "tif_boundaries_inactive",              "5eit-itsp", "geojson", "Boundaries - Inactive Tax Increment Financing Districts",
  "tif_investment_committee_decisions",   "nm3d-wkdd", "csv",     "TIF Investment Committee Decisions - Historical",
  "tif_request_review",                   "39jp-wa43", "csv",     "TIF Request Review",
  "tif_job_increment_creation",           "vci7-3z5g", "csv",     "TIF Annual Report - Job and Increment Creation",
  "tif_annual_report_new_rdas",           "8zuz-r9gs", "csv",     "TIF Annual Report - New Redevelopment Agreements"
)

fetch_text <- function(url) {
  httr2::request(url) |>
    httr2::req_retry(
      max_tries = 10,
      is_transient = function(resp) httr2::resp_status(resp) %in% c(429, 500, 502, 503, 504),
      backoff = function(attempt) 5 * attempt
    ) |>
    httr2::req_perform() |>
    httr2::resp_body_string()
}

fetch_file <- function(url, dest) {
  httr2::request(url) |>
    httr2::req_retry(
      max_tries = 10,
      is_transient = function(resp) httr2::resp_status(resp) %in% c(429, 500, 502, 503, 504),
      backoff = function(attempt) 5 * attempt
    ) |>
    httr2::req_perform(path = dest)
}

records <- vector("list", nrow(datasets))

for (i in seq_len(nrow(datasets))) {
  slug <- datasets$slug[i]
  id <- datasets$dataset_id[i]
  fmt <- datasets$format[i]
  outfile <- file.path("../output", paste0(slug, ".", fmt))
  tmpfile <- file.path("../temp", paste0(slug, ".", fmt))

  count_url <- paste0(socrata_base, "/resource/", id, ".json?$select=count(*)%20as%20n")
  expected_rows <- as.integer(jsonlite::fromJSON(fetch_text(count_url))$n[1])
  stopifnot(is.finite(expected_rows), expected_rows > 0L)

  if (fmt == "csv") {
    limit <- max(50000L, expected_rows + 1000L)
    url <- paste0(socrata_base, "/resource/", id, ".csv?$limit=", limit)
    fetch_file(url, tmpfile)
    check_df <- read_csv(tmpfile, col_types = cols(.default = col_character()), show_col_types = FALSE)
    received_rows <- nrow(check_df)
    stopifnot(received_rows == expected_rows)
    stopifnot(file.rename(tmpfile, outfile))
    ReportData(outfile)
  } else {
    limit <- max(1000L, expected_rows + 100L)
    url <- paste0(socrata_base, "/resource/", id, ".geojson?$limit=", limit)
    fetch_file(url, tmpfile)
    check_sf <- sf::st_read(tmpfile, quiet = TRUE)
    received_rows <- nrow(check_sf)
    stopifnot(received_rows == expected_rows)
    geom_types <- unique(as.character(sf::st_geometry_type(check_sf)))
    stopifnot(all(geom_types %in% c("POLYGON", "MULTIPOLYGON")))
    stopifnot(file.rename(tmpfile, outfile))
  }

  cat(sprintf("Downloaded %s (%s): %d rows\n", basename(outfile), id, received_rows))
  records[[i]] <- tibble(
    slug = slug,
    dataset_id = id,
    format = fmt,
    description = datasets$description[i],
    url = url,
    expected_rows = expected_rows,
    received_rows = received_rows,
    bytes = as.numeric(file.size(outfile)),
    sha256 = paste0(openssl::sha256(file(outfile)), collapse = ""),
    retrieved_on = Sys.Date()
  )
}

manifest <- bind_rows(records)
SaveData(manifest, "slug", "../output/portal_tif_supplemental_downloads.csv")
