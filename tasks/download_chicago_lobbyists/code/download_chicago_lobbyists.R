# setwd("tasks/download_chicago_lobbyists/code")
# Fresh acquisition of Chicago Board of Ethics Lobbyist Data from the Chicago Data Portal (Socrata).
# Downloads all 8 active relational tables (2014-present: lobbyists, employers, clients, combinations,
# lobbying activity, compensation, political contributions, gifts) plus the 2010-2013 historical
# registries for uninterrupted 2010-present client-lobbyist coverage matching eLMS. Every file is
# written to ../temp, verified against Socrata's exact count(*), atomically moved unchanged into
# ../output/, and logged via ReportData + SHA-256 manifest.
socrata_base <- "https://data.cityofchicago.org"

source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

datasets <- tribble(
  ~slug,                            ~dataset_id, ~description,
  "lobbyists",                      "tq3e-t5yq", "Lobbyist Data - Lobbyists",
  "lobbyist_employers",             "dmeb-2zra", "Lobbyist Data - Employers",
  "lobbyist_clients",               "g8p5-y4m5", "Lobbyist Data - Clients",
  "lobbyist_employer_client_combo", "2eqz-3nvz", "Lobbyist Data - Lobbyist, Employer, Client Combinations",
  "lobbying_activity",              "pahz-egmi", "Lobbyist Data - Lobbying Activity",
  "lobbyist_compensation",          "dw2f-w78u", "Lobbyist Data - Compensation",
  "lobbyist_contributions",         "p9p7-vfqc", "Lobbyist Data - Contributions",
  "lobbyist_gifts",                 "5d79-9xqr", "Lobbyist Data - Gifts",
  "lobbyist_registry_2010_hist",    "2ft4-4uik", "Lobbyist Data - Historical - Lobbyist Registry - 2010",
  "lobbyist_registry_2011_hist",    "tpf5-fgtw", "Lobbyist Data - Historical - Lobbyist Registry - 2011",
  "lobbyist_registry_2012_hist",    "vf9u-9xcm", "Lobbyist Data - Historical - Lobbyist Registry - 2012",
  "lobbyist_registry_2013_hist",    "7eyu-q9ez", "Lobbyist Data - Historical - Lobbyist Registry - 2013"
)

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

fetch_file <- function(url, dest) {
  httr2::request(url) |>
    httr2::req_timeout(600) |>
    httr2::req_retry(
      max_tries = 8,
      is_transient = function(resp) httr2::resp_status(resp) %in% c(429, 500, 502, 503, 504),
      backoff = function(attempt) 10 * attempt
    ) |>
    httr2::req_perform(path = dest)
}

records <- vector("list", nrow(datasets))

for (i in seq_len(nrow(datasets))) {
  slug <- datasets$slug[i]
  id <- datasets$dataset_id[i]
  outfile <- file.path("../output", paste0(slug, ".csv"))
  tmpfile <- file.path("../temp", paste0(slug, ".csv"))
  unlink(tmpfile)

  count_url <- paste0(socrata_base, "/resource/", id, ".json?$select=count(*)%20as%20n")
  expected_rows <- as.integer(jsonlite::fromJSON(fetch_text(count_url))$n[1])
  stopifnot(is.finite(expected_rows), expected_rows > 0L)

  limit <- max(50000L, expected_rows + 1000L)
  url <- sprintf("%s/resource/%s.csv?$limit=%d", socrata_base, id, limit)
  fetch_file(url, tmpfile)
  stopifnot(file.exists(tmpfile), file.size(tmpfile) > 100)

  # Use readr first (strict RFC-4180 handling of embedded newlines in action_sought), verifying exact row count.
  check_df <- readr::read_csv(
    tmpfile,
    col_types = readr::cols(.default = readr::col_character()),
    show_col_types = FALSE,
    progress = FALSE
  )
  received_rows <- nrow(check_df)
  if (received_rows != expected_rows) {
    stop(sprintf(
      "Row count mismatch for %s (%s): received %d, expected %d",
      slug, id, received_rows, expected_rows
    ), call. = FALSE)
  }

  stopifnot(file.rename(tmpfile, outfile))
  ReportData(outfile)

  cat(sprintf("Downloaded %s (%s): %d rows, %d cols (%.2f MB)\n",
    basename(outfile), id, received_rows, ncol(check_df), file.size(outfile) / 1e6))

  records[[i]] <- tibble(
    slug = slug,
    dataset_id = id,
    description = datasets$description[i],
    url = url,
    expected_rows = expected_rows,
    received_rows = received_rows,
    n_cols = ncol(check_df),
    bytes = as.numeric(file.size(outfile)),
    sha256 = paste0(openssl::sha256(file(outfile)), collapse = ""),
    retrieved_on = Sys.Date()
  )
}

manifest <- bind_rows(records)
SaveData(manifest, "slug", "../output/chicago_lobbyist_downloads.csv")
