# setwd("tasks/parse_rda_amendments/code")
# Extracts embedded text (first 25 pages) and Cook County 14-digit PINs (up to page 60) from the
# controlling ordinance PDFs of every TIF Redevelopment Agreement / amendment ordinance in
# ../input/elms_tif_matters.parquet, using parallel tesseract OCR (pages 1-8) on scanned image-only PDFs.
# Caching extracted text in ../output/elms_rda_pdf_text.parquet lets parse_rda_amendments.R iterate in seconds.
ocr_workers <- 6L

source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

matters <- arrow::read_parquet("../input/elms_tif_matters.parquet")
pdf_manifest <- read_csv("../input/elms_tif_pdf_manifest.csv", show_col_types = FALSE) |>
  mutate(pdf_path = if_else(!is.na(local_file), file.path("../input/elms_tif_pdfs", basename(local_file)), NA_character_))

rda_matters <- matters |>
  filter(
    type == "Ordinance",
    spending_channel == "private_rda" | grepl("redevelopment\\s+agreement", coalesce(title, ""), ignore.case = TRUE)
  ) |>
  left_join(select(pdf_manifest, matter_id, pdf_file = file_name, pdf_path, pdf_status = source_status),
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

extract_pdf_text <- function(path, first_page = 1L, last_page = 25L) {
  if (is.na(path) || !file.exists(path)) return("")
  out <- suppressWarnings(system2(
    "pdftotext", c("-f", as.character(first_page), "-l", as.character(last_page), path, "-"),
    stdout = TRUE, stderr = FALSE
  ))
  paste(out, collapse = "\n")
}

ocr_pdf_pages <- function(path, last_page = 8L) {
  work_dir <- tempfile("rda_ocr_", tmpdir = "../temp")
  dir.create(work_dir, recursive = TRUE, showWarnings = FALSE)
  on.exit(unlink(work_dir, recursive = TRUE), add = TRUE)
  prefix <- file.path(work_dir, "page")
  status <- suppressWarnings(system2(
    "pdftoppm", c("-f", "1", "-l", as.character(last_page), "-r", "150", "-gray", "-png", path, prefix),
    stdout = FALSE, stderr = FALSE
  ))
  if (status != 0L) return("")
  imgs <- sort(list.files(work_dir, pattern = "\\.png$", full.names = TRUE))
  if (length(imgs) == 0L) return("")
  texts <- vapply(imgs, function(img) {
    out <- suppressWarnings(system2("tesseract", c(img, "stdout", "--psm", "6"), stdout = TRUE, stderr = FALSE))
    paste(out, collapse = "\n")
  }, character(1))
  paste(texts, collapse = "\n")
}

extract_one <- function(i) {
  mid <- rda_matters$matter_id[i]
  rec <- rda_matters$record_number[i]
  pdf_file <- rda_matters$pdf_file[i]
  pdf_path <- rda_matters$pdf_path[i]
  pages <- get_pdf_pages(pdf_path)

  if (is.na(pdf_path) || !file.exists(pdf_path)) {
    return(tibble(
      matter_id = mid, record_number = rec, pdf_file = pdf_file, pdf_pages = pages,
      text_method = "no_pdf", text_first_25p = "", extracted_chars = 0L, pins = list(character())
    ))
  }

  is_amend_cand <- grepl("(?i)\\bamend|\\brestat|\\bmodif|\\bexten|revised\\s+redevelopment|restructuring", coalesce(rda_matters$title[i], ""), perl = TRUE)
  max_emb_pg <- if (is_amend_cand) 60L else 25L
  max_ocr_pg <- if (is_amend_cand) 14L else 8L

  raw_txt <- extract_pdf_text(pdf_path, 1L, max_emb_pg)
  text_method <- "embedded_text"
  if (nchar(trimws(raw_txt)) < 200L && !is.na(pages) && pages > 0L) {
    raw_txt <- ocr_pdf_pages(pdf_path, min(max_ocr_pg, pages))
    text_method <- if (nchar(trimws(raw_txt)) >= 100L) paste0("ocr_first_", max_ocr_pg, "p") else "ocr_empty"
  }

  pins_found <- unique(str_extract_all(raw_txt, pin_re)[[1]])
  if (length(pins_found) == 0L && text_method == "embedded_text" && !is.na(pages) && pages > max_emb_pg) {
    extra_txt <- extract_pdf_text(pdf_path, max_emb_pg + 1L, min(80L, pages))
    pins_found <- unique(str_extract_all(extra_txt, pin_re)[[1]])
  }
  pins_found <- sort(unique(pins_found))

  tibble(
    matter_id = mid,
    record_number = rec,
    pdf_file = pdf_file,
    pdf_pages = pages,
    text_method = text_method,
    text_first_25p = raw_txt,
    extracted_chars = nchar(str_squish(raw_txt)),
    pins = list(pins_found)
  )
}

cat(sprintf("Extracting text for %d RDA ordinances using %d workers...\n", nrow(rda_matters), ocr_workers))
extracted <- bind_rows(parallel::mclapply(seq_len(nrow(rda_matters)), extract_one, mc.cores = ocr_workers))
stopifnot(nrow(extracted) == nrow(rda_matters), !anyDuplicated(extracted$matter_id))
print(count(extracted, text_method, sort = TRUE))

SaveData(extracted, "matter_id", "../output/elms_rda_pdf_text.parquet")
