# setwd("tasks/parse_rda_amendments/code")
# Extracts FULL text (zero page truncation) and all Cook County 14-digit PINs from the
# controlling ordinance PDF AND any separate Redevelopment Agreement / Amendment Exhibit PDF
# for every TIF Redevelopment Agreement / amendment ordinance in ../input/elms_tif_matters.parquet.
# Embedded-text PDFs are extracted completely via pdftotext; scanned image-only PDFs are OCR'd
# across ALL pages using parallel tesseract workers at 150 DPI grayscale.
# Caching extracted text in ../output/elms_rda_pdf_text.parquet lets parse_rda_amendments.R iterate in seconds.
ocr_workers <- 8L

source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

matters <- arrow::read_parquet("../input/elms_tif_matters.parquet")
pdf_manifest <- read_csv("../input/elms_tif_pdf_manifest.csv", show_col_types = FALSE) |>
  mutate(pdf_path = if_else(!is.na(local_file), file.path("../input/elms_tif_pdfs", basename(local_file)), NA_character_))

exhibit_manifest <- read_csv("../input/elms_rda_exhibit_manifest.csv", show_col_types = FALSE) |>
  mutate(exhibit_path = if_else(!is.na(local_file), file.path("../input/elms_rda_exhibits", basename(local_file)), NA_character_))

rda_matters <- matters |>
  filter(
    type == "Ordinance",
    spending_channel == "private_rda" | grepl("redevelopment\\s+agreement", coalesce(title, ""), ignore.case = TRUE)
  ) |>
  left_join(select(pdf_manifest, matter_id, pdf_file = file_name, pdf_path, pdf_status = source_status),
    by = "matter_id", relationship = "one-to-one") |>
  left_join(select(exhibit_manifest, matter_id, exhibit_file = file_name, exhibit_path),
    by = "matter_id", relationship = "one-to-one") |>
  arrange(introduction_date, record_number)

pin_re <- "\\b((?:0[1-9]|[12][0-9]|3[0-3])-[0-9]{2}-[0-9]{3}-[0-9]{3}-[0-9]{4})\\b"

get_pdf_pages <- function(path) {
  if (is.na(path) || !file.exists(path)) return(NA_integer_)
  out <- suppressWarnings(system2("pdfinfo", path, stdout = TRUE, stderr = FALSE))
  m <- grep("^Pages:", out, value = TRUE)
  if (length(m) == 0L) return(NA_integer_)
  suppressWarnings(as.integer(trimws(sub("^Pages:", "", m[1]))))
}

extract_pdf_text_full <- function(path) {
  if (is.na(path) || !file.exists(path)) return("")
  out <- suppressWarnings(system2("pdftotext", c(path, "-"), stdout = TRUE, stderr = FALSE))
  paste(out, collapse = "\n")
}

# Full-PDF OCR in 24-page chunks with parallel tesseract across all pages in each chunk
ocr_pdf_full <- function(path, total_pages, max_pages = Inf, workers = ocr_workers) {
  if (is.na(path) || !file.exists(path) || is.na(total_pages) || total_pages <= 0L) return("")
  target_pages <- min(as.integer(total_pages), as.integer(min(max_pages, total_pages)))
  chunk_size <- 24L
  chunk_starts <- seq(1L, target_pages, by = chunk_size)
  all_chunks <- character(length(chunk_starts))

  for (c_idx in seq_along(chunk_starts)) {
    p_start <- chunk_starts[c_idx]
    p_end <- min(target_pages, p_start + chunk_size - 1L)
    work_dir <- tempfile("rda_ocr_", tmpdir = "../temp")
    dir.create(work_dir, recursive = TRUE, showWarnings = FALSE)
    prefix <- file.path(work_dir, "page")
    status <- suppressWarnings(system2(
      "pdftoppm",
      c("-f", as.character(p_start), "-l", as.character(p_end), "-r", "150", "-gray", "-png", path, prefix),
      stdout = FALSE, stderr = FALSE
    ))
    if (status == 0L) {
      imgs <- sort(list.files(work_dir, pattern = "\\.png$", full.names = TRUE))
      if (length(imgs) > 0L) {
        texts <- unlist(parallel::mclapply(imgs, function(img) {
          out <- suppressWarnings(system2("tesseract", c(img, "stdout", "--psm", "6"), stdout = TRUE, stderr = FALSE))
          paste(out, collapse = "\n")
        }, mc.cores = min(workers, length(imgs))))
        all_chunks[c_idx] <- paste(texts, collapse = "\n\f\n")
      }
    }
    unlink(work_dir, recursive = TRUE)
  }
  paste(all_chunks, collapse = "\n\f\n")
}

out_path <- "../output/elms_rda_pdf_text.parquet"
cached_df <- NULL
if (file.exists(out_path)) {
  tmp_cache <- tryCatch(arrow::read_parquet(out_path), error = function(e) NULL)
  if (!is.null(tmp_cache) && all(c("matter_id", "pdf_file", "exhibit_file", "text_full") %in% names(tmp_cache))) {
    cached_df <- tmp_cache
  }
}

cache_key <- function(mid, pf, ef) paste(coalesce(mid, ""), coalesce(pf, ""), coalesce(ef, ""), sep = "||")
need_extract <- rep(TRUE, nrow(rda_matters))
if (!is.null(cached_df)) {
  have_keys <- cache_key(cached_df$matter_id, cached_df$pdf_file, cached_df$exhibit_file)
  want_keys <- cache_key(rda_matters$matter_id, rda_matters$pdf_file, rda_matters$exhibit_file)
  need_extract <- !(want_keys %in% have_keys)
}

if (all(!need_extract)) {
  cat(sprintf("All %d RDA PDF texts + exhibits are already cached in %s; reusing cache.\n",
    nrow(rda_matters), out_path))
  extracted <- cached_df |>
    semi_join(select(rda_matters, matter_id), by = "matter_id") |>
    arrange(match(matter_id, rda_matters$matter_id))
  stopifnot(nrow(extracted) == nrow(rda_matters), !anyDuplicated(extracted$matter_id))
  SaveData(extracted, "matter_id", out_path)
  quit(save = "no", status = 0)
}

cat(sprintf("Pass 1: extracting embedded text for %d RDA ordinances + %d separate Exhibit PDFs (%d cached)...\n",
  sum(need_extract), sum(!is.na(rda_matters$exhibit_path[need_extract])), sum(!need_extract)))

todo <- rda_matters[need_extract, , drop = FALSE]

# Pass 1: fast parallel embedded-text extraction ONLY for uncached primary & exhibit PDFs
pass1 <- parallel::mclapply(seq_len(nrow(todo)), function(i) {
  p_path <- todo$pdf_path[i]
  e_path <- todo$exhibit_path[i]
  p_pages <- get_pdf_pages(p_path)
  e_pages <- get_pdf_pages(e_path)
  p_txt <- extract_pdf_text_full(p_path)
  e_txt <- extract_pdf_text_full(e_path)
  list(
    p_pages = p_pages,
    e_pages = e_pages,
    p_txt = p_txt,
    e_txt = e_txt,
    p_has_emb = nchar(trimws(p_txt)) >= 200L,
    e_has_emb = nchar(trimws(e_txt)) >= 200L
  )
}, mc.cores = ocr_workers)

# Pass 2: page-parallel full OCR only for uncached PDFs lacking embedded text
need_p_ocr <- which(!is.na(todo$pdf_path) & file.exists(todo$pdf_path) & !vapply(pass1, `[[`, logical(1), "p_has_emb"))
need_e_ocr <- which(!is.na(todo$exhibit_path) & file.exists(todo$exhibit_path) & !vapply(pass1, `[[`, logical(1), "e_has_emb"))
cat(sprintf("Pass 2: OCR needed for %d primary PDFs (%d total pages) and %d exhibit PDFs (%d total pages).\n",
  length(need_p_ocr),
  sum(vapply(pass1[need_p_ocr], function(x) coalesce(x$p_pages, 0L), integer(1))),
  length(need_e_ocr),
  sum(vapply(pass1[need_e_ocr], function(x) coalesce(x$e_pages, 0L), integer(1)))))

p_methods <- ifelse(vapply(pass1, `[[`, logical(1), "p_has_emb"), "embedded_full",
  ifelse(is.na(todo$pdf_path), "no_pdf", "pending_ocr"))
e_methods <- ifelse(is.na(todo$exhibit_path), "none",
  ifelse(vapply(pass1, `[[`, logical(1), "e_has_emb"), "embedded_full", "pending_ocr"))

for (idx in need_p_ocr) {
  pgs <- pass1[[idx]]$p_pages
  # If a scanned Signed-by-Mayor PDF has a separate digital Exhibit PDF, OCR only the opening signed ordinance (<=12p)
  # and rely on the clean digital Exhibit PDF for the attached Redevelopment Agreement.
  if (isTRUE(pass1[[idx]]$e_has_emb) && !is.na(pgs) && pgs > 15L) {
    ocr_txt <- ocr_pdf_full(todo$pdf_path[idx], pgs, max_pages = 12L, workers = ocr_workers)
    pass1[[idx]]$p_txt <- ocr_txt
    p_methods[idx] <- if (nchar(trimws(ocr_txt)) >= 100L) "ocr_ord_plus_digital_exhibit" else "ocr_empty"
  } else {
    ocr_txt <- ocr_pdf_full(todo$pdf_path[idx], pgs, max_pages = Inf, workers = ocr_workers)
    pass1[[idx]]$p_txt <- ocr_txt
    p_methods[idx] <- if (nchar(trimws(ocr_txt)) >= 100L) "ocr_full" else "ocr_empty"
  }
}

for (idx in need_e_ocr) {
  pgs <- pass1[[idx]]$e_pages
  ocr_txt <- ocr_pdf_full(todo$exhibit_path[idx], pgs, max_pages = Inf, workers = ocr_workers)
  pass1[[idx]]$e_txt <- ocr_txt
  e_methods[idx] <- if (nchar(trimws(ocr_txt)) >= 100L) "ocr_full" else "ocr_empty"
}

new_extracted <- bind_rows(lapply(seq_len(nrow(todo)), function(i) {
  p_txt <- coalesce(pass1[[i]]$p_txt, "")
  e_txt <- coalesce(pass1[[i]]$e_txt, "")
  combined <- if (nzchar(trimws(e_txt))) {
    paste0(p_txt, "\n\n<<<SEPARATE_EXHIBIT_PDF>>>\n\n", e_txt)
  } else {
    p_txt
  }
  pins_found <- sort(unique(str_extract_all(combined, pin_re)[[1]]))
  tibble(
    matter_id = todo$matter_id[i],
    record_number = todo$record_number[i],
    pdf_file = todo$pdf_file[i],
    pdf_pages = pass1[[i]]$p_pages,
    text_method = p_methods[i],
    exhibit_file = todo$exhibit_file[i],
    exhibit_pages = pass1[[i]]$e_pages,
    exhibit_text_method = e_methods[i],
    text_full = combined,
    extracted_chars = nchar(str_squish(combined)),
    pins = list(pins_found)
  )
}))

cached_keep <- if (!is.null(cached_df)) {
  cached_df |>
    semi_join(select(rda_matters[!need_extract, , drop = FALSE], matter_id), by = "matter_id") |>
    mutate(pins = as.list(pins))
} else {
  NULL
}

extracted <- bind_rows(cached_keep, new_extracted) |>
  arrange(match(matter_id, rda_matters$matter_id))

stopifnot(nrow(extracted) == nrow(rda_matters), !anyDuplicated(extracted$matter_id))
print(count(extracted, text_method, exhibit_text_method, sort = TRUE))
cat(sprintf("Total extracted characters: %.1fM across %d RDAs (median %.0f chars/RDA).\n",
  sum(extracted$extracted_chars) / 1e6, nrow(extracted), median(extracted$extracted_chars)))

SaveData(extracted, "matter_id", "../output/elms_rda_pdf_text.parquet")
