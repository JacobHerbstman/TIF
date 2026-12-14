# parse_rda_amendments

## Purpose

Extracts FULL text (zero page truncation) from controlling TIF Redevelopment Agreement (RDA) ordinance PDFs and separate 2023–2026 RDA Exhibit A PDFs, and parses structured original-agreement and amendment terms into `elms_tif_amendment_parsed.parquet`.

Two-stage build with incremental cache reuse so iterative parser improvements run in seconds without re-running OCR:

1. `extract_rda_pdf_text.R` — Extracts all pages via `pdftotext` (with full-document page-parallel 8-core `tesseract` OCR fallback at 150 DPI for image-only PDFs and separate Exhibit A PDFs) plus all Cook County 14-digit PINs into `elms_rda_pdf_text.parquet`.
2. `parse_rda_amendments.R` — Parses full ordinance + Exhibit A text into `elms_tif_amendment_parsed.parquet`: Section 3.01 scheduled commencement/completion dates and relative completion months, Section 4.03 Maximum City Funds caps, project budgets, jobs/affordable-unit covenants, amendment sequences, parent ordinance citations/links, addresses, PINs, change types, old/new caps, old/new completion dates, and verbatim `recital_snippet`.

## Inputs

- `input/elms_tif_matters.parquet` (from `tasks/build_elms_tif_tables`)
- `input/elms_tif_pdf_manifest.csv` and `input/elms_tif_pdfs/` (from `tasks/download_elms_tif`)
- `input/elms_rda_exhibit_manifest.csv` and `input/elms_rda_exhibits/` (from `tasks/download_elms_tif`)

## Outputs

- `output/elms_rda_pdf_text.parquet`
- `output/elms_tif_amendment_parsed.parquet`
