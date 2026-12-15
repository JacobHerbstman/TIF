# setwd("tasks/parse_rda_eds/code")
# Extracts layout-preserved Economic Disclosure Statement (EDS) text across ALL post-2010 private TIF
# Redevelopment Agreement ordinances from three PDF sources:
#   1. Main controlling ordinance PDFs containing embedded EDS sections (pdftotext -layout)
#   2. Standalone 2023-2026 EDS*.pdf attachments (pdftotext -layout + 12-worker parallel layout OCR)
#   3. Original introduced O*.pdf files for Substitute Ordinances (SO*) whose substitute dropped the EDS
# Caches extracted layout text in ../output/elms_eds_layout_text.parquet so downstream parsing iterates
# in seconds without repeating OCR.
ocr_workers <- 14L
Sys.setenv(OMP_THREAD_LIMIT = "1")

source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

matters <- arrow::read_parquet("../input/elms_tif_matters.parquet") |>
  filter(type == "Ordinance", spending_channel == "private_rda") |>
  select(matter_id, record_number, file_year)

rda_text <- arrow::read_parquet("../input/elms_rda_pdf_text.parquet") |>
  select(matter_id, main_text_method = text_method, main_text_full = text_full)

main_manifest <- read_csv("../input/elms_tif_pdf_manifest.csv", show_col_types = FALSE) |>
  mutate(pdf_path = if_else(!is.na(local_file), file.path("../input/elms_tif_pdfs", basename(local_file)), NA_character_)) |>
  select(matter_id, file_name, pdf_path)

eds_manifest <- read_csv("../input/elms_eds_pdf_manifest.csv", show_col_types = FALSE) |>
  mutate(pdf_path = if_else(!is.na(local_file), file.path("../input/elms_eds_pdfs", basename(local_file)), NA_character_)) |>
  select(matter_id, pdf_role, storage_id, file_name, pdf_path)

# Identify main ordinance PDFs that actually contain filled-out EDS sections (not just boilerplate Section 2 mentions)
eds_sig_re <- "(?i)DISCLOSING\\s+PARTY|RETAINED\\s+PARTIES|FAMILIAL\\s+RELATIONSHIPS\\s+WITH\\s+ELECTED|DISCLOSURE\\s+OF\\s+OWNERSHIP\\s+INTERESTS"

main_with_eds <- matters |>
  inner_join(rda_text, by = "matter_id", relationship = "one-to-one") |>
  inner_join(main_manifest, by = "matter_id", relationship = "one-to-one") |>
  filter(!is.na(pdf_path), file.exists(pdf_path), grepl(eds_sig_re, coalesce(main_text_full, ""), perl = TRUE)) |>
  transmute(
    doc_key = paste0(matter_id, "::main_ordinance_pdf::primary"),
    matter_id, record_number, file_year,
    source_role = "main_ordinance_pdf",
    file_name,
    pdf_path,
    prior_text_method = main_text_method
  )

supp_eds <- matters |>
  inner_join(eds_manifest, by = "matter_id", relationship = "one-to-many") |>
  filter(!is.na(pdf_path), file.exists(pdf_path)) |>
  transmute(
    doc_key = paste0(matter_id, "::", pdf_role, "::", storage_id),
    matter_id, record_number, file_year,
    source_role = pdf_role,
    file_name,
    pdf_path,
    prior_text_method = NA_character_
  )

target_docs <- bind_rows(main_with_eds, supp_eds) |>
  arrange(file_year, record_number, source_role, doc_key)

stopifnot(!anyDuplicated(target_docs$doc_key))
cat(sprintf(
  "Queued %d EDS source PDFs across %d unique RDA matters (%d main_ordinance, %d separate_eds, %d orig_intro_sub).\n",
  nrow(target_docs), n_distinct(target_docs$matter_id),
  sum(target_docs$source_role == "main_ordinance_pdf"),
  sum(target_docs$source_role == "separate_eds_pdf"),
  sum(target_docs$source_role == "original_intro_for_substitute")
))

# Reuse cached extraction ONLY for doc_keys with verified non-empty EDS content
out_path <- "../output/elms_eds_layout_text.parquet"
cached_df <- if (file.exists(out_path)) {
  arrow::read_parquet(out_path) |>
    filter(extract_method != "ocr_empty", has_eds_content %in% TRUE)
} else {
  NULL
}
cached_keys <- if (!is.null(cached_df)) cached_df$doc_key else character()
need_extract <- !(target_docs$doc_key %in% cached_keys)

if (!any(need_extract)) {
  cat(sprintf("All %d EDS source PDFs are already cached in %s; reusing cache.\n", nrow(target_docs), out_path))
  extracted <- cached_df |>
    semi_join(select(target_docs, doc_key), by = "doc_key") |>
    arrange(match(doc_key, target_docs$doc_key))
  stopifnot(nrow(extracted) == nrow(target_docs), !anyDuplicated(extracted$doc_key))
  SaveData(extracted, "doc_key", out_path)
  quit(save = "no", status = 0)
}

get_pdf_pages <- function(path) {
  out <- suppressWarnings(system2("pdfinfo", path, stdout = TRUE, stderr = FALSE))
  m <- grep("^Pages:", out, value = TRUE)
  if (length(m) == 0L) return(NA_integer_)
  suppressWarnings(as.integer(trimws(sub("^Pages:", "", m[1]))))
}

extract_layout_text <- function(path) {
  out <- suppressWarnings(system2("pdftotext", c("-layout", path, "-"), stdout = TRUE, stderr = FALSE))
  paste(out, collapse = "\n")
}

# Page-parallel layout-preserving OCR (150 DPI grayscale + tesseract preserve_interword_spaces=1)
ocr_pdf_layout <- function(path, total_pages, workers = ocr_workers) {
  if (is.na(total_pages) || total_pages <= 0L) return("")
  chunk_size <- 24L
  chunk_starts <- seq(1L, total_pages, by = chunk_size)
  all_chunks <- character(length(chunk_starts))

  for (c_idx in seq_along(chunk_starts)) {
    p_start <- chunk_starts[c_idx]
    p_end <- min(total_pages, p_start + chunk_size - 1L)
    work_dir <- tempfile("eds_ocr_", tmpdir = "../temp")
    dir.create(work_dir, recursive = TRUE, showWarnings = FALSE)
    prefix <- file.path(work_dir, "page")
    suppressWarnings(system2(
      "pdftoppm",
      c("-r", "140", "-gray", "-png", "-f", as.character(p_start), "-l", as.character(p_end), path, prefix),
      stdout = FALSE, stderr = FALSE
    ))
    imgs <- sort(list.files(work_dir, pattern = "\\.png$", full.names = TRUE))
    if (length(imgs) > 0L) {
      page_txts <- parallel::mclapply(imgs, function(img) {
        out <- suppressWarnings(system2(
          "tesseract",
          c(img, "stdout", "--psm", "6", "-c", "preserve_interword_spaces=1"),
          stdout = TRUE, stderr = FALSE
        ))
        paste(out, collapse = "\n")
      }, mc.cores = min(workers, length(imgs)))
      all_chunks[c_idx] <- paste(unlist(page_txts), collapse = "\f")
    }
    unlink(work_dir, recursive = TRUE)
  }
  paste(all_chunks, collapse = "\f")
}

todo <- target_docs[need_extract, , drop = FALSE]
cat(sprintf("Pass 1: extracting pdftotext -layout for %d uncached EDS PDFs (%d cached)...\n",
  nrow(todo), sum(!need_extract)))

pass1 <- parallel::mclapply(seq_len(nrow(todo)), function(i) {
  p <- todo$pdf_path[i]
  pgs <- get_pdf_pages(p)
  txt <- extract_layout_text(p)
  list(pages = pgs, txt = txt, has_emb = nchar(gsub("[^A-Za-z0-9]", "", txt)) >= 200L)
}, mc.cores = ocr_workers)

need_ocr <- which(!vapply(pass1, `[[`, logical(1), "has_emb"))
total_ocr_pages <- sum(vapply(pass1[need_ocr], function(x) coalesce(x$pages, 0L), integer(1)))
cat(sprintf("Pass 2: layout-preserving OCR needed for %d scanned PDFs (%d total pages, %d workers)...\n",
  length(need_ocr), total_ocr_pages, ocr_workers))

methods <- ifelse(vapply(pass1, `[[`, logical(1), "has_emb"), "embedded_layout", "pending_ocr")

pages_done <- 0L
for (idx in need_ocr) {
  pgs <- pass1[[idx]]$pages
  cat(sprintf("  [%d/%d] OCR %s (%s, %d pages)...\n",
    which(need_ocr == idx), length(need_ocr), todo$record_number[idx], basename(todo$file_name[idx]), coalesce(pgs, 0L)))
  ocr_txt <- ocr_pdf_layout(todo$pdf_path[idx], pgs, workers = ocr_workers)
  pass1[[idx]]$txt <- ocr_txt
  methods[idx] <- if (nchar(gsub("[^A-Za-z0-9]", "", ocr_txt)) >= 100L) "ocr_layout_full" else "ocr_empty"
  pages_done <- pages_done + coalesce(pgs, 0L)
}

# For main_ordinance_pdf / original_intro_for_substitute, trim to EDS-relevant pages so Parquet stays lean
# while keeping 100% of every EDS packet, Schedule A/B, Ownership Chart, Retained Parties, and Appendix B.
trim_to_eds_pages <- function(txt, role) {
  if (role == "separate_eds_pdf") return(txt)
  pages <- strsplit(txt, "\f", fixed = TRUE)[[1]]
  if (length(pages) <= 1L) return(txt)
  eds_start_re <- "(?i)CITY\\s+OF\\s+CHICAGO\\s+ECONOMIC\\s+DISCLOSURE|ECONOMIC\\s+DISCLOSURE\\s+STATEMENT\\s+AND\\s+AFFIDAVIT|SECTION\\s+[I1]\\s*[-–—:]?\\s*GENERAL\\s+INFORMATION|DISCLOSURE\\s+OF\\s+OWNERSHIP\\s+INTERESTS|DISCLOSURE\\s+OF\\s+RETAINED\\s+PARTIES|FAMILIAL\\s+RELATIONSHIPS\\s+WITH\\s+ELECTED"
  # Ignore Section 2 RDA Definitions ("Economic Disclosure Statement" shall mean...)
  hits <- which(grepl(eds_start_re, pages, perl = TRUE) & !grepl("(?i)\"Economic\\s+Disclosure\\s+Statement\"\\s+shall\\s+mean", pages, perl = TRUE))
  if (length(hits) == 0L) return("")
  # Keep from first real EDS page through the end of the PDF (EDS packets sit in the back exhibits)
  first_p <- max(1L, min(hits) - 1L)
  paste(pages[first_p:length(pages)], collapse = "\f")
}

new_extracted <- bind_rows(lapply(seq_len(nrow(todo)), function(i) {
  raw_t <- coalesce(pass1[[i]]$txt, "")
  eds_t <- trim_to_eds_pages(raw_t, todo$source_role[i])
  has_eds <- grepl(eds_sig_re, eds_t, perl = TRUE)
  tibble(
    doc_key = todo$doc_key[i],
    matter_id = todo$matter_id[i],
    record_number = todo$record_number[i],
    file_year = todo$file_year[i],
    source_role = todo$source_role[i],
    file_name = todo$file_name[i],
    pdf_pages = pass1[[i]]$pages,
    extract_method = methods[i],
    has_eds_content = has_eds,
    eds_chars = nchar(eds_t),
    text_layout = eds_t
  )
}))

cached_keep <- if (!is.null(cached_df)) {
  cached_df |> semi_join(select(target_docs[!need_extract, , drop = FALSE], doc_key), by = "doc_key")
} else {
  NULL
}

extracted <- bind_rows(cached_keep, new_extracted) |>
  arrange(match(doc_key, target_docs$doc_key))

stopifnot(nrow(extracted) == nrow(target_docs), !anyDuplicated(extracted$doc_key))
print(count(extracted, source_role, extract_method, has_eds_content, sort = TRUE))
cat(sprintf("Total EDS layout text cached: %.1fM chars across %d PDFs (%d unique RDAs with real EDS).\n",
  sum(extracted$eds_chars) / 1e6,
  nrow(extracted),
  n_distinct(extracted$matter_id[extracted$has_eds_content])))

SaveData(extracted, "doc_key", out_path)
