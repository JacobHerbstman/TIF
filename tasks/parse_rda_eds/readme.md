# parse_rda_eds

## Purpose

Extracts layout-preserved Economic Disclosure Statement (EDS) text across ALL post-2010 Chicago TIF private Redevelopment Agreement ordinances (`private_rda`, 2010–2026) from three sources — main ordinance PDFs (`elms_tif_pdfs`), standalone 2023–2026 `EDS*.pdf` attachments (`elms_eds_pdfs`), and original introduced `O*.pdf` ordinances for Substitute Ordinances (`SO*`) — and parses structured ownership, retained-party, and General Contractor tables:

1. **`elms_eds_layout_text.parquet`** — Cached full-text extraction preserving horizontal table columns via `pdftotext -layout` (digital/embedded PDFs) and 12-worker parallel `tesseract -c preserve_interword_spaces=1` (scanned redacted PDFs).
2. **`rda_eds_filings.parquet`** — 1 row per individual EDS Disclosing Party packet filed inside an RDA (tracing multi-tier LLC holding stacks).
3. **`rda_eds_owners.parquet`** — Beneficial owners (>7.5% interest from Section II.B.2 & attached Ownership Schedules) and managing members/officers/directors (Section II.B.1), with verbatim evidence snippets.
4. **`rda_eds_retained_parties.parquet`** — Section IV Retained Parties (Lobbyists, Attorneys, General Contractors, Architects, Consultants, Accountants) with role classification, reported fees, and verbatim evidence snippets.
5. **`rda_eds_general_contractors.parquet`** — Unified ordinance-level General Contractor table combining RDA Section 2 definitions and EDS Section IV retained parties.
6. **`desc_eds_coverage_audit.csv`** — Transparent coverage and quality audit across all post-2010 RDAs (digital/clean-OCR vs. handwritten/noisy-OCR vs. no EDS attached).

## Inputs

- `input/elms_tif_matters.parquet` (from `tasks/build_elms_tif_tables`)
- `input/elms_tif_pdf_manifest.csv`, `input/elms_tif_pdfs` (from `tasks/download_elms_tif`)
- `input/elms_eds_pdf_manifest.csv`, `input/elms_eds_pdfs` (from `tasks/download_elms_eds`)
- `input/elms_rda_pdf_text.parquet`, `input/elms_tif_amendment_parsed.parquet` (from `tasks/parse_rda_amendments`)

## Outputs

- `output/elms_eds_layout_text.parquet`
- `output/rda_eds_filings.parquet`
- `output/rda_eds_owners.parquet`
- `output/rda_eds_retained_parties.parquet`
- `output/rda_eds_general_contractors.parquet`
- `output/desc_eds_coverage_audit.csv`
