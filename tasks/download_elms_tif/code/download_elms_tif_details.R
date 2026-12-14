# setwd("tasks/download_elms_tif/code")
# Full eLMS detail records (actions, votes, sponsors, attachments, relations, supersededBy) for every
# TIF-relevant matter in ../output/elms_matter_index.jsonl. Selection combines:
#   1. TIF-relevant matterCategory values (TAX INCREMENT FINANCING DISTRICTS*, AGREEMENTS | Redevelopment,
#      FINANCE FUNDS | Redevelopment, and all AGREEMENTS | Intergovernmental so TIF IGAs whose title omits
#      "TIF" are never dropped before inspection).
#   2. High-recall keyword sweep across title and shortTitle (redevelopment agreement, tax increment, TIF,
#      SBIF, Small Business Improvement, TIFWorks, Neighborhood Improvement Fund, Retail Thrive,
#      redevelopment plan/area/project, and amended and restated).
#   3. Multi-family bond, loan, and program-fund Ordinances (BONDS & BOND ISSUES,
#      AGREEMENTS | Loan & Security, FINANCE FUNDS | Multi-Family Program Funds) because 2021-2026
#      DOH/DPD affordable housing deals frequently bundle TIF financing inside housing bond/loan
#      omnibus ordinances whose short title omits "TIF" and "redevelopment agreement".
# Deduplicated on matterId. Resumable via ../temp/elms_tif_details.partial.jsonl; output is published
# atomically only after every selected matterId is verified present once.
api_url <- "https://api.chicityclerkelms.chicago.gov/matter/"

source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

keyword_pattern <- paste0(
  "(?i)(tax\\s+increment|\\bT\\.?I\\.?F\\.?\\b|redevelopment\\s+agreement|",
  "redevelopment\\s+project\\s+and\\s+plan|redevelopment\\s+plan\\s+and\\s+project|",
  "redevelopment\\s+area|small\\s+business\\s+improvement|\\bSBIF\\b|",
  "TIF\\s*Works|neighborhood\\s+improvement\\s+fund|retail\\s+thrive|",
  "amended\\s+and\\s+restated)"
)
bond_housing_pattern <- "(?i)multi-?family|housing\\s+(?:revenue\\s+)?bonds?|program\\s+funds|low[- ]income|affordable|redevelopment|sales\\s+tax\\s+securitization"

index <- unlist(lapply(readLines("../output/elms_matter_index.jsonl", warn = FALSE), function(page) {
  jsonlite::fromJSON(page, simplifyVector = FALSE)$data
}), recursive = FALSE)

selected_matters <- Filter(function(m) {
  cat_val <- m$matterCategory %||% ""
  typ_val <- m$type %||% ""
  title_val <- paste(m$title %||% "", m$shortTitle %||% "")
  cat_match <- startsWith(cat_val, "TAX INCREMENT FINANCING DISTRICTS") ||
    cat_val %in% c(
      "AGREEMENTS | Redevelopment",
      "FINANCE FUNDS | Redevelopment",
      "AGREEMENTS | Intergovernmental"
    )
  kw_match <- grepl(keyword_pattern, title_val, perl = TRUE)
  bond_housing_match <- identical(typ_val, "Ordinance") &&
    cat_val %in% c(
      "BONDS & BOND ISSUES",
      "AGREEMENTS | Loan & Security",
      "FINANCE FUNDS | Multi-Family Program Funds"
    ) &&
    grepl(bond_housing_pattern, title_val, perl = TRUE)
  cat_match || kw_match || bond_housing_match
}, index)

selected <- tibble(
  matter_id = vapply(selected_matters, function(m) m$matterId, character(1)),
  record_number = vapply(selected_matters, function(m) m$recordNumber %||% NA_character_, character(1)),
  matter_category = vapply(selected_matters, function(m) m$matterCategory %||% NA_character_, character(1))
) |>
  distinct(matter_id, .keep_all = TRUE)
stopifnot(nrow(selected) > 0L, !anyDuplicated(selected$matter_id))
cat(sprintf("Selected %d unique candidate TIF/RDA/IGA/SBIF matters from %d indexed matters.\n",
  nrow(selected), length(index)))

partial <- "../temp/elms_tif_details.partial.jsonl"
received <- if (file.exists(partial)) readLines(partial, warn = FALSE) else character()
received_ids <- vapply(received, function(body) {
  jsonlite::fromJSON(body, simplifyVector = FALSE)$matterId
}, character(1), USE.NAMES = FALSE)

pending <- setdiff(selected$matter_id, received_ids)
cat(sprintf("Already cached: %d; remaining to fetch: %d.\n", length(received_ids), length(pending)))

for (idx in seq_along(pending)) {
  matter_id <- pending[idx]
  body <- httr2::request(paste0(api_url, matter_id)) |>
    httr2::req_retry(
      max_tries = 60,
      is_transient = function(resp) httr2::resp_status(resp) %in% c(429, 500, 502, 503, 504),
      backoff = function(attempt) min(60, 15 * attempt)
    ) |>
    httr2::req_perform() |>
    httr2::resp_body_string()
  stopifnot(!grepl("\n", body, fixed = TRUE), jsonlite::fromJSON(body, simplifyVector = FALSE)$matterId == matter_id)
  cat(body, "\n", file = partial, sep = "", append = TRUE)
  if (idx %% 100L == 0L || idx == length(pending)) {
    cat(sprintf("Fetched %d/%d remaining matters\n", idx, length(pending)))
  }
}

details <- readLines(partial, warn = FALSE)
detail_ids <- vapply(details, function(body) {
  jsonlite::fromJSON(body, simplifyVector = FALSE)$matterId
}, character(1), USE.NAMES = FALSE)
# Keep only the current selection in canonical order (allows clean re-selection without stale partial rows).
keep_pos <- match(selected$matter_id, detail_ids)
stopifnot(!anyNA(keep_pos))
details <- details[keep_pos]
stopifnot(length(details) == nrow(selected))

writeLines(details, "../temp/elms_tif_details.jsonl", useBytes = TRUE)
stopifnot(file.rename("../temp/elms_tif_details.jsonl", "../output/elms_tif_details.jsonl"))
SaveData(
  selected |> mutate(
    sha256 = vapply(details, function(body) as.character(openssl::sha256(charToRaw(body))), character(1), USE.NAMES = FALSE),
    retrieved_on = Sys.Date()
  ),
  "matter_id",
  "../output/elms_tif_detail_requests.csv"
)
