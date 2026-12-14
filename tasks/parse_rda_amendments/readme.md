# parse_rda_amendments

## Purpose

Extracts text from controlling TIF Redevelopment Agreement (RDA) ordinance PDFs and parses structured amendment and project metadata into `elms_tif_amendment_parsed.parquet`.

Two-stage build so iterative parser improvements run in seconds without re-running OCR:

1. `extract_rda_pdf_text.R` — Extracts the first 25 pages via `pdftotext` (with parallel 6-core `tesseract` OCR fallback on pages 1–8 for image-only PDFs) plus Cook County 14-digit PINs through page 60 into `elms_rda_pdf_text.parquet`.
2. `parse_rda_amendments.R` — Parses ordinance captions and recitals into `elms_tif_amendment_parsed.parquet` (`is_rda_amendment`, `amendment_sequence`, `parent_ordinance_number`, `parent_ordinance_date`, `parent_matter_id`, `tif_district_name`, `developer_entity`, `property_addresses[]`, `pins[]`, `change_types[]`, `stated_tif_cap`, `old_tif_cap`, `new_tif_cap`, `old_completion_date`, `new_completion_date`, `defers_terms_to_exhibit`, and verbatim `recital_snippet`).

## Inputs

- `input/elms_tif_matters.parquet` (from `tasks/build_elms_tif_tables`)
- `input/elms_tif_pdf_manifest.csv` (from `tasks/download_elms_tif`)
- `input/elms_tif_pdfs/` (from `tasks/download_elms_tif`)

## Outputs

- `output/elms_rda_pdf_text.parquet`
- `output/elms_tif_amendment_parsed.parquet`
