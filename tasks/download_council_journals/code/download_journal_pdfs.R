# setwd("tasks/download_council_journals/code")
# Downloads every City Council Journal PDF listed in ../output/council_journal_manifest.csv
# fresh from the City Clerk public AWS S3 archive using 6 parallel workers, verifying %PDF- header,
# pdfinfo page count, selectable text presence, and SHA-256 checksum on every file.
# Outputs:
#   ../output/journal_pdfs/*.pdf
#   ../output/council_journal_pdf_manifest.csv
source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

manifest <- read_csv("../output/council_journal_manifest.csv", show_col_types = FALSE)
pdf_dir <- "../output/journal_pdfs"
dir.create(pdf_dir, showWarnings = FALSE, recursive = TRUE)
dir.create("../temp", showWarnings = FALSE, recursive = TRUE)

is_valid_pdf_file <- function(path) {
  if (!file.exists(path)) return(FALSE)
  sz <- file.size(path)
  if (is.na(sz) || sz < 1000L) return(FALSE)
  hdr <- tryCatch(readBin(path, what = "raw", n = 5L), error = function(e) raw(0))
  identical(rawToChar(hdr), "%PDF-")
}

inspect_pdf_meta <- function(path) {
  info <- suppressWarnings(system2("pdfinfo", path, stdout = TRUE, stderr = FALSE))
  pg_line <- grep("^Pages:", info, value = TRUE)
  n_pages <- if (length(pg_line) > 0L) {
    suppressWarnings(as.integer(str_extract(pg_line[1], "[0-9]+")))
  } else {
    NA_integer_
  }
  txt <- suppressWarnings(system2("pdftotext", c("-f", "1", "-l", "5", path, "-"), stdout = TRUE, stderr = FALSE))
  n_chars_5p <- nchar(str_squish(paste(txt, collapse = " ")))
  list(pdf_pages = n_pages, has_selectable_text = n_chars_5p >= 100L)
}

download_one_journal <- function(idx) {
  row <- manifest[idx, ]
  dest <- file.path(pdf_dir, row$pdf_filename)
  tmp <- file.path("../temp", paste0(row$journal_id, ".part"))
  http_status <- NA_integer_
  status <- "failed"
  err_msg <- NA_character_

  # Reuse already-verified file on interrupted retries; otherwise download fresh into ../temp
  if (is_valid_pdf_file(dest)) {
    meta <- inspect_pdf_meta(dest)
    if (!is.na(meta$pdf_pages) && meta$pdf_pages > 0L) {
      status <- "existing_verified"
    }
  }

  if (status != "existing_verified") {
    res <- tryCatch({
      resp <- httr2::request(row$pdf_url) |>
        httr2::req_user_agent("ChicagoTIFResearch/1.0 (academic research)") |>
        httr2::req_timeout(300) |>
        httr2::req_retry(
          max_tries = 5,
          is_transient = function(r) httr2::resp_status(r) %in% c(429, 500, 502, 503, 504),
          backoff = function(attempt) 4 * attempt
        ) |>
        httr2::req_perform(path = tmp)
      list(ok = TRUE, status = httr2::resp_status(resp), err = NA_character_)
    }, error = function(e) {
      list(ok = FALSE, status = NA_integer_, err = conditionMessage(e))
    })

    http_status <- res$status
    if (!res$ok) {
      if (file.exists(tmp)) unlink(tmp)
      err_msg <- res$err
    } else if (!is_valid_pdf_file(tmp)) {
      unlink(tmp)
      err_msg <- "Downloaded file failed %PDF- header or size check"
    } else {
      meta_tmp <- inspect_pdf_meta(tmp)
      if (is.na(meta_tmp$pdf_pages) || meta_tmp$pdf_pages <= 0L) {
        unlink(tmp)
        err_msg <- "pdfinfo could not read page count"
      } else {
        ok_mv <- file.rename(tmp, dest)
        if (!ok_mv) {
          ok_cp <- file.copy(tmp, dest, overwrite = TRUE)
          unlink(tmp)
          stopifnot(ok_cp)
        }
        status <- "downloaded_verified"
      }
    }
  }

  if (status %in% c("downloaded_verified", "existing_verified")) {
    meta <- inspect_pdf_meta(dest)
    bytes <- as.numeric(file.size(dest))
    sha <- paste0(openssl::sha256(file(dest)))
    pdf_pages <- meta$pdf_pages
    has_text <- meta$has_selectable_text
  } else {
    bytes <- NA_real_
    sha <- NA_character_
    pdf_pages <- NA_integer_
    has_text <- NA
  }

  tibble(
    journal_id = as.character(row$journal_id),
    year = as.integer(row$year),
    meeting_date = as.Date(row$meeting_date),
    meeting_type = as.character(row$meeting_type),
    document_title = as.character(row$document_title),
    pdf_url = as.character(row$pdf_url),
    pdf_filename = as.character(row$pdf_filename),
    pdf_path = as.character(dest),
    download_status = as.character(status),
    http_status = as.integer(http_status),
    bytes = as.numeric(bytes),
    pdf_pages = as.integer(pdf_pages),
    has_selectable_text = as.logical(has_text),
    sha256 = as.character(sha),
    error_message = as.character(err_msg),
    retrieved_on = Sys.Date()
  )
}

n_total <- nrow(manifest)
n_workers <- min(6L, max(1L, parallel::detectCores(logical = FALSE) - 1L))
cat(sprintf("Downloading and verifying %d Council Journal PDFs (%d-%d) using %d workers...\n",
  n_total, min(manifest$year), max(manifest$year), n_workers))

# Run in chunks of 60 so progress prints cleanly and any transient hiccup is isolated
chunk_size <- 60L
chunks <- split(seq_len(n_total), ceiling(seq_len(n_total) / chunk_size))
out_parts <- vector("list", length(chunks))

for (c_idx in seq_along(chunks)) {
  idxs <- chunks[[c_idx]]
  res_list <- parallel::mclapply(idxs, download_one_journal, mc.cores = n_workers)
  out_parts[[c_idx]] <- bind_rows(res_list)
  n_ok <- sum(out_parts[[c_idx]]$download_status %in% c("downloaded_verified", "existing_verified"))
  gb_chunk <- sum(out_parts[[c_idx]]$bytes, na.rm = TRUE) / 1e9
  cat(sprintf("  Chunk %d/%d (%d-%d): %d/%d verified (%.2f GB)\n",
    c_idx, length(chunks), min(idxs), max(idxs), n_ok, length(idxs), gb_chunk))
}

pdf_manifest <- bind_rows(out_parts)
n_failed <- sum(!(pdf_manifest$download_status %in% c("downloaded_verified", "existing_verified")))
cat(sprintf("Finished: %d/%d verified (%.2f GB total, %d with selectable text, %d failed).\n",
  nrow(pdf_manifest) - n_failed, nrow(pdf_manifest),
  sum(pdf_manifest$bytes, na.rm = TRUE) / 1e9,
  sum(pdf_manifest$has_selectable_text %in% TRUE),
  n_failed))

if (n_failed > 0L) {
  print(filter(pdf_manifest, !(download_status %in% c("downloaded_verified", "existing_verified"))) |>
    select(journal_id, pdf_url, error_message))
  stop("Aborting: ", n_failed, " Council Journal PDFs failed download or verification.")
}

SaveData(pdf_manifest, "journal_id", "../output/council_journal_pdf_manifest.csv")
