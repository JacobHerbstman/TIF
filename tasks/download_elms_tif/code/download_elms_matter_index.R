# setwd("tasks/download_elms_tif/code")
# Snapshot of the Chicago City Clerk's legislative records: metadata for every matter by month of introduction
# from the eLMS API (https://api.chicityclerkelms.chicago.gov; public, no key). Each line of the output JSONL
# is one API response body exactly as received. Completed months are cached in ../temp so an interrupted run
# resumes cleanly; ../output/elms_matter_index.jsonl is published atomically only after every month verifies.
first_month <- as.Date("2010-01-01")
last_month <- as.Date("2026-12-01")
page_size <- 500L
api_url <- "https://api.chicityclerkelms.chicago.gov/matter"

source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

get_page <- function(url) {
  response <- httr2::request(url) |>
    httr2::req_retry(
      max_tries = 30,
      is_transient = function(resp) httr2::resp_status(resp) %in% c(429, 500, 502, 503, 504),
      backoff = function(attempt) min(60, 10 * attempt)
    ) |>
    httr2::req_perform()
  httr2::resp_body_string(response)
}

page_url <- function(month, skip) {
  filter <- sprintf(
    "introductionDate ge %sT00:00:00Z and introductionDate lt %sT00:00:00Z",
    month, seq(month, by = "month", length.out = 2)[2]
  )
  paste0(
    api_url, "?filter=", utils::URLencode(filter, reserved = TRUE),
    "&top=", page_size, "&skip=", skip, "&sort=recordNumber%20asc"
  )
}

cache_dir <- "../temp/elms_index_months"
dir.create(cache_dir, recursive = TRUE, showWarnings = FALSE)

months <- seq(first_month, last_month, by = "month")
pages <- character()
requests <- list()
matter_ids <- list()

for (i in seq_along(months)) {
  month <- months[i]
  month_label <- format(month, "%Y-%m")
  month_jsonl <- file.path(cache_dir, paste0(month_label, ".jsonl"))
  month_meta <- file.path(cache_dir, paste0(month_label, ".csv"))

  if (file.exists(month_jsonl) && file.exists(month_meta)) {
    month_pages <- readLines(month_jsonl, warn = FALSE)
    month_req <- read_csv(month_meta, show_col_types = FALSE,
      col_types = cols(month = col_character(), skip = col_integer(), url = col_character(),
        matters_in_month = col_integer(), matters_in_page = col_integer(), sha256 = col_character()))
  } else {
    month_pages <- character()
    month_req_list <- list()
    skip <- 0L
    repeat {
      url <- page_url(month, skip)
      body <- get_page(url)
      parsed <- jsonlite::fromJSON(body, simplifyVector = FALSE)
      stopifnot(!grepl("\n", body, fixed = TRUE), parsed$meta$skip == skip)
      month_pages <- c(month_pages, body)
      month_req_list[[length(month_req_list) + 1L]] <- tibble(
        month = month_label,
        skip = skip,
        url = url,
        matters_in_month = as.integer(parsed$meta$count),
        matters_in_page = as.integer(length(parsed$data)),
        sha256 = as.character(openssl::sha256(charToRaw(body)))
      )
      skip <- skip + page_size
      if (skip >= parsed$meta$count) break
    }
    month_req <- bind_rows(month_req_list)
    stopifnot(sum(month_req$matters_in_page) == month_req$matters_in_month[1])
    writeLines(month_pages, paste0(month_jsonl, ".tmp"), useBytes = TRUE)
    write_csv(month_req, paste0(month_meta, ".tmp"))
    stopifnot(
      file.rename(paste0(month_jsonl, ".tmp"), month_jsonl),
      file.rename(paste0(month_meta, ".tmp"), month_meta)
    )
    if (i %% 24L == 0L || i == length(months)) {
      cat(sprintf("Downloaded through %s (%d/%d months)\n", month_label, i, length(months)))
    }
  }

  pages <- c(pages, month_pages)
  requests[[length(requests) + 1L]] <- month_req
  for (body in month_pages) {
    parsed <- jsonlite::fromJSON(body, simplifyVector = FALSE)
    if (length(parsed$data) > 0L) {
      matter_ids[[length(matter_ids) + 1L]] <- tibble(
        month = month_label,
        matter_id = vapply(parsed$data, function(m) m$matterId, character(1))
      )
    }
  }
}

requests <- bind_rows(requests) |> mutate(retrieved_on = Sys.Date())
by_month <- summarise(requests, received = sum(matters_in_page), expected = first(matters_in_month), .by = month)
matter_ids <- bind_rows(matter_ids)
stopifnot(all(by_month$received == by_month$expected), !anyDuplicated(matter_ids$matter_id))

cat(sprintf("Verified %d unique matters across %d monthly pages.\n", nrow(matter_ids), nrow(requests)))
writeLines(pages, "../temp/elms_matter_index.jsonl", useBytes = TRUE)
stopifnot(file.rename("../temp/elms_matter_index.jsonl", "../output/elms_matter_index.jsonl"))
SaveData(requests, c("month", "skip"), "../output/elms_matter_index_requests.csv")
