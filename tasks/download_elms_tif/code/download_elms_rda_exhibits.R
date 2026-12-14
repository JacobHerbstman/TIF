# setwd("tasks/download_elms_tif/code")
# Downloads the controlling separate Redevelopment Agreement / Amendment Exhibit PDF for
# eLMS Ordinance matters where the City Clerk uploaded the Exhibit A / Form of Redevelopment
# Agreement separately from the short signed Ordinance (common from mid-2023 onward).
# Strictly skips Economic Disclosure Statements (EDS), letters, tracking sheets, legal
# descriptions, maps, plats, and superseded "[Now Substituted]" drafts.
# Verified PDFs are saved under ../output/elms_rda_exhibits/ and logged in
# ../output/elms_rda_exhibit_manifest.csv.
source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

exhibit_dir <- "../output/elms_rda_exhibits"
dir.create(exhibit_dir, recursive = TRUE, showWarnings = FALSE)

primary_manifest <- read_csv("../output/elms_tif_pdf_manifest.csv", show_col_types = FALSE) |>
  select(matter_id, primary_url = url, primary_file = file_name)

matters <- lapply(readLines("../output/elms_tif_details.jsonl", warn = FALSE), jsonlite::fromJSON, simplifyVector = FALSE)
ordinances <- Filter(function(m) identical(m$type, "Ordinance"), matters)

# Restrict to potential RDA / housing-loan / TIF redevelopment ordinances
is_rda_candidate_matter <- function(m) {
  cat_l <- tolower(m$matterCategory %||% "")
  ttl_l <- tolower(m$title %||% "")
  grepl("redevelopment", cat_l) ||
    grepl("redevelopment\\s+agreement|loan\\s+and\\s+security|restructuring\\s+agreement|multi-family\\s+program|housing\\s+revenue\\s+bonds", ttl_l)
}

rda_ords <- Filter(is_rda_candidate_matter, ordinances)

cands <- bind_rows(lapply(rda_ords, function(m) {
  atts <- m$attachments %||% list()
  if (length(atts) == 0L) return(NULL)
  bind_rows(lapply(seq_along(atts), function(k) {
    a <- atts[[k]]
    tibble(
      matter_id = m$matterId,
      record_number = m$recordNumber %||% NA_character_,
      attachment_index = k,
      attachment_type = a$attachmentType %||% NA_character_,
      file_name = a$fileName %||% NA_character_,
      url = a$path %||% NA_character_
    )
  }))
})) |>
  left_join(primary_manifest, by = "matter_id", relationship = "many-to-one") |>
  filter(
    !is.na(url),
    tolower(tools::file_ext(url)) == "pdf",
    is.na(primary_url) | url != primary_url
  ) |>
  mutate(
    fn_l = tolower(coalesce(file_name, "")),
    is_junk = grepl(
      "\\beds\\b|disclosure|letter|transmittal|tracking|cover\\s+sheet|rule\\s*14|notice|mailing|map|plat|survey|certificate|legal\\s+desc|legal\\s+to\\s+redev|exhibit\\s+a\\s+legal|lot\\s+listing|excluded\\s+city\\s+lots|applicants|separated\\s+costs|now\\s+substituted|w9|signature\\s+page|ordinance\\.pdf$|original\\s+ordinance",
      fn_l
    ),
    has_rda_word = grepl("redevelopment\\s+agreement|redev\\s+agree|\\brda\\b|amended\\s+redevelopment|first\\s+amendment|second\\s+amendment|third\\s+amendment|agreement\\s+with\\s+attachments", fn_l),
    has_exhibit_word = grepl("exhibit\\s*[a1bce]|exh\\s*[a1bce]|ex\\s*[a1bce]|replaced\\s+exhibit", fn_l),
    is_sub = grepl("substitute|revised|replaced|amended", fn_l),
    is_orig_draft = grepl("\\boriginal\\b", fn_l),
    score = if_else(is_junk, -100L, 0L) +
      if_else(has_rda_word, 50L, 0L) +
      if_else(has_exhibit_word, 20L, 0L) +
      if_else(is_sub, 15L, 0L) -
      if_else(is_orig_draft, 10L, 0L)
  ) |>
  filter(score >= 20L) |>
  distinct(matter_id, url, .keep_all = TRUE) |>
  arrange(matter_id, desc(score), attachment_index) |>
  group_by(matter_id) |>
  slice_head(n = 1L) |>
  ungroup() |>
  mutate(
    safe_rec = gsub("[^A-Za-z0-9._-]+", "_", coalesce(record_number, matter_id)),
    storage_id = tools::file_path_sans_ext(basename(url)),
    local_file = file.path(exhibit_dir, paste0(safe_rec, "_EX_", storage_id, ".pdf"))
  )

cat(sprintf("Selected %d separate RDA Exhibit PDFs across %d candidate RDA matters.\n",
  nrow(cands), length(rda_ords)))

pdf_sig <- charToRaw("%PDF")
pending <- which(!file.exists(cands$local_file))
cat(sprintf("Already present: %d; downloading: %d.\n", nrow(cands) - length(pending), length(pending)))

empty_urls <- character()
missing_urls <- character()
invalid_urls <- character()

for (batch in split(pending, ceiling(seq_along(pending) / 40))) {
  received <- file.path("../temp", basename(cands$local_file[batch]))
  requests <- lapply(cands$url[batch], function(url) {
    httr2::request(url) |>
      httr2::req_retry(
        max_tries = 10,
        is_transient = function(resp) httr2::resp_status(resp) %in% c(429, 500, 502, 503, 504),
        backoff = function(attempt) 15 * attempt
      )
  })
  responses <- httr2::req_perform_parallel(
    requests, paths = received, max_active = 8, on_error = "continue", progress = FALSE
  )
  for (j in seq_along(batch)) {
    i <- batch[j]
    if (inherits(responses[[j]], "httr2_http_404")) {
      missing_urls <- c(missing_urls, cands$url[i])
      unlink(received[j])
    } else if (inherits(responses[[j]], "error")) {
      stop(sprintf("Failed to download RDA Exhibit %s: %s", cands$url[i], conditionMessage(responses[[j]])))
    } else if (!file.exists(received[j]) || file.size(received[j]) == 0L) {
      empty_urls <- c(empty_urls, cands$url[i])
      unlink(received[j])
    } else {
      head_bytes <- readBin(received[j], what = "raw", n = 4L)
      if (!identical(head_bytes, pdf_sig)) {
        invalid_urls <- c(invalid_urls, cands$url[i])
        unlink(received[j])
      } else {
        stopifnot(file.rename(received[j], cands$local_file[i]))
      }
    }
  }
}

manifest <- cands |>
  mutate(
    source_status = case_when(
      file.exists(local_file) ~ "downloaded",
      url %in% missing_urls ~ "http_404",
      url %in% empty_urls ~ "empty_response",
      url %in% invalid_urls ~ "invalid_pdf",
      TRUE ~ "missing"
    ),
    bytes = if_else(source_status == "downloaded", as.numeric(file.size(local_file)), NA_real_),
    sha256 = vapply(seq_len(n()), function(k) {
      if (source_status[k] == "downloaded") paste0(openssl::sha256(file(local_file[k])), collapse = "") else NA_character_
    }, character(1)),
    local_file = if_else(source_status == "downloaded", local_file, NA_character_),
    retrieved_on = Sys.Date()
  ) |>
  select(
    matter_id, record_number, attachment_type, file_name, score, url,
    source_status, local_file, bytes, sha256, retrieved_on
  )

cat(sprintf("Downloaded %d / %d separate RDA Exhibit PDFs (%d failed).\n",
  sum(manifest$source_status == "downloaded"), nrow(manifest), sum(manifest$source_status != "downloaded")))
stopifnot(all(manifest$source_status == "downloaded"))

SaveData(manifest, "matter_id", "../output/elms_rda_exhibit_manifest.csv")
