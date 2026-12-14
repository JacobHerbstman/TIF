# setwd("tasks/download_elms_tif/code")
# Downloads the single controlling Legislation PDF for every Ordinance matter in ../output/elms_tif_details.jsonl.
# Priority per matter:
#   1. Only attachmentType == "Legislation" and PDF extension (skips EDS, Exhibits, Committee Letters, Miscellaneous).
#   2. If the matter has a substitute attachment ("SO..." or "Substitute"), prefer the substitute over the introduced "O...".
#   3. Among ties, prefer "Signed by Mayor", then "compiled", then "rescan", then shortest canonical filename.
# Downloaded files are verified to start with %PDF, saved atomically under ../output/elms_tif_pdfs/,
# and cataloged in ../output/elms_tif_pdf_manifest.csv.
source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

pdf_dir <- "../output/elms_tif_pdfs"
dir.create(pdf_dir, recursive = TRUE, showWarnings = FALSE)

matters <- lapply(readLines("../output/elms_tif_details.jsonl", warn = FALSE), jsonlite::fromJSON, simplifyVector = FALSE)
ordinances <- Filter(function(m) identical(m$type, "Ordinance"), matters)

all_leg <- bind_rows(lapply(ordinances, function(m) {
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
  filter(attachment_type == "Legislation", !is.na(url), tolower(tools::file_ext(url)) == "pdf") |>
  mutate(
    fn_lower = tolower(coalesce(file_name, "")),
    is_sub_file = grepl("^s[o0][0-9]|substitute", fn_lower),
    is_signed = grepl("signed\\s+by\\s+mayor", fn_lower),
    is_compiled = grepl("compiled", fn_lower),
    is_rescan = grepl("rescan", fn_lower),
    is_non_ord = grepl("\\bw9\\b|letter|cover", fn_lower),
    # Score controlling version: Substitute > Signed > Compiled > Rescan > Standard Ordinance > Stray non-ordinance
    priority_score = if_else(is_non_ord, -100L, 0L) +
      if_else(is_sub_file, 100L, 0L) +
      if_else(is_signed, 30L, 0L) +
      if_else(is_compiled, 20L, 0L) +
      if_else(is_rescan, 10L, 0L)
  ) |>
  # Deduplicate identical URLs within a matter, then pick the single highest-priority controlling Legislation PDF.
  distinct(matter_id, url, .keep_all = TRUE) |>
  arrange(matter_id, desc(priority_score), nchar(fn_lower), attachment_index) |>
  group_by(matter_id) |>
  mutate(n_legislation_pdfs = n()) |>
  slice_head(n = 1L) |>
  ungroup() |>
  mutate(
    safe_rec = gsub("[^A-Za-z0-9._-]+", "_", coalesce(record_number, matter_id)),
    storage_id = tools::file_path_sans_ext(basename(url)),
    local_file = file.path(pdf_dir, paste0(safe_rec, "_", storage_id, ".pdf"))
  )

stopifnot(nrow(all_leg) > 0L, !anyDuplicated(all_leg$matter_id))
cat(sprintf("Selected %d controlling Legislation PDFs for %d TIF/RDA/IGA Ordinances.\n",
  nrow(all_leg), length(ordinances)))

pdf_sig <- charToRaw("%PDF")
empty_urls <- character()
missing_urls <- character()
invalid_urls <- character()

pending <- which(!file.exists(all_leg$local_file))
cat(sprintf("Already present: %d; downloading: %d.\n", nrow(all_leg) - length(pending), length(pending)))

for (batch_idx in seq_along(split(pending, ceiling(seq_along(pending) / 50)))) {
  batch <- split(pending, ceiling(seq_along(pending) / 50))[[batch_idx]]
  received <- file.path("../temp", basename(all_leg$local_file[batch]))
  requests <- lapply(all_leg$url[batch], function(url) {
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
      missing_urls <- c(missing_urls, all_leg$url[i])
      if (file.exists(received[j])) file.remove(received[j])
      next
    }
    if (inherits(responses[[j]], "error")) stop(responses[[j]])
    if (!file.exists(received[j]) || file.size(received[j]) == 0) {
      empty_urls <- c(empty_urls, all_leg$url[i])
      if (file.exists(received[j])) file.remove(received[j])
      next
    }
    head_bytes <- readBin(received[j], "raw", 4L)
    if (!identical(head_bytes, pdf_sig)) {
      invalid_urls <- c(invalid_urls, all_leg$url[i])
      file.remove(received[j])
      next
    }
    stopifnot(file.rename(received[j], all_leg$local_file[i]))
  }
  cat(sprintf("Completed PDF batch %d (%d/%d downloaded so far)\n",
    batch_idx, sum(file.exists(all_leg$local_file)), nrow(all_leg)))
}

manifest <- all_leg |>
  mutate(
    source_status = case_when(
      url %in% empty_urls ~ "empty_at_source",
      url %in% missing_urls ~ "missing_at_source",
      url %in% invalid_urls ~ "non_pdf_bytes",
      file.exists(local_file) ~ "received",
      TRUE ~ "missing_local"
    ),
    local_file = if_else(source_status == "received", local_file, NA_character_),
    bytes = if_else(source_status == "received", as.numeric(file.size(local_file)), 0),
    sha256 = vapply(local_file, function(f) {
      if (is.na(f)) NA_character_ else as.character(openssl::sha256(file(f)))
    }, character(1), USE.NAMES = FALSE),
    retrieved_on = Sys.Date()
  ) |>
  select(
    matter_id, record_number, file_name, url, n_legislation_pdfs,
    is_sub_file, is_signed, source_status, local_file, bytes, sha256, retrieved_on
  )

stopifnot(all(manifest$source_status != "missing_local"))
cat(sprintf("PDF manifest ready: %d received, %d missing/empty/invalid.\n",
  sum(manifest$source_status == "received"), sum(manifest$source_status != "received")))
SaveData(manifest, "matter_id", "../output/elms_tif_pdf_manifest.csv")
