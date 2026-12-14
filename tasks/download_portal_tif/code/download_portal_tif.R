# setwd("tasks/download_portal_tif/code")
# Fresh acquisition of Chicago Data Portal (Socrata) TIF tables, TIF district boundaries,
# and Chicago ward boundary maps (2003-2015, 2015-2023, 2023-present).
# Every file is downloaded into ../temp, verified against Socrata's count(*) (for CSVs)
# or opened with sf::st_read (for GeoJSONs, asserting all 50 wards on ward maps),
# and atomically moved into ../output/.
socrata_base <- "https://data.cityofchicago.org"

source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

datasets <- tribble(
  ~slug,                                  ~dataset_id, ~format,   ~endpoint,    ~description,
  "tif_annual_report_projects",           "72uz-ikdv", "csv",     "resource",   "TIF Annual Report - Projects",
  "tif_funded_rda_iga_projects",          "mex4-ppfc", "csv",     "resource",   "TIF Funded RDA and IGA Projects",
  "tif_economic_development_projects",    "iekz-rtng", "csv",     "resource",   "Financial Incentive Projects - (TIF-Funded) Economic Development",
  "tif_itemized_expenditures",            "umwj-yc4m", "csv",     "resource",   "TIF Annual Report - Itemized List of Expenditures",
  "tif_special_tax_allocation_fund",      "qm7s-3ctt", "csv",     "resource",   "TIF Annual Report - Analysis of Special Tax Allocation Fund",
  "tif_sbif_grants",                      "etqr-sz5x", "csv",     "resource",   "Financial Incentive Projects - Small Business Improvement Fund (SBIF)",
  "tif_tifworks_grants",                  "v7gx-e2v6", "csv",     "resource",   "Financial Incentive Projects - TIFWorks",
  "tif_status_eligibility",               "3qsz-jemf", "csv",     "resource",   "TIF Status and Eligibility",
  "tif_boundaries_historical",            "2xxm-9stc", "geojson", "resource",   "Boundaries - Tax Increment Financing Districts (Historical)",
  "tif_boundaries_current",               "eejr-xtfb", "geojson", "resource",   "Boundaries - Tax Increment Financing Districts (Current)",
  "wards_2003_2015",                      "72b6-8fe8", "geojson", "resource",   "Boundaries - Wards (2003-2015)",
  "wards_2015_2023",                      "k9yb-bpqx", "geojson", "resource",   "Boundaries - Wards (2015-2023)",
  "wards_2023_present",                   "p293-wvbd", "geojson", "resource",   "Boundaries - Wards (2023-)"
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
  endpoint <- datasets$endpoint[i]
  outfile <- file.path("../output", paste0(slug, ".", fmt))
  tmpfile <- file.path("../temp", paste0(slug, ".", fmt))

  if (endpoint == "resource") {
    count_url <- paste0(socrata_base, "/resource/", id, ".json?$select=count(*)%20as%20n")
    expected_rows <- as.integer(jsonlite::fromJSON(fetch_text(count_url))$n[1])
    stopifnot(is.finite(expected_rows), expected_rows > 0L)
  } else {
    expected_rows <- NA_integer_
  }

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
    if (endpoint == "geospatial") {
      url <- paste0(socrata_base, "/api/geospatial/", id, "?method=export&format=GeoJSON")
    } else {
      limit <- max(1000L, expected_rows + 100L)
      url <- paste0(socrata_base, "/resource/", id, ".geojson?$limit=", limit)
    }
    fetch_file(url, tmpfile)
    check_sf <- sf::st_read(tmpfile, quiet = TRUE)
    received_rows <- nrow(check_sf)
    if (!is.na(expected_rows)) stopifnot(received_rows == expected_rows)
    geom_types <- unique(as.character(sf::st_geometry_type(check_sf)))
    stopifnot(all(geom_types %in% c("POLYGON", "MULTIPOLYGON")))
    if (startsWith(slug, "wards_")) {
      ward_col <- intersect(c("ward", "WARD", "ward_id"), names(check_sf))[1]
      stopifnot(!is.na(ward_col))
      ward_nums <- suppressWarnings(as.integer(check_sf[[ward_col]]))
      stopifnot(setequal(na.omit(ward_nums), 1:50))
    }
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
    sha256 = as.character(openssl::sha256(file(outfile))),
    retrieved_on = Sys.Date()
  )
}

manifest <- bind_rows(records)
SaveData(manifest, "slug", "../output/portal_tif_downloads.csv")
