# download_elms_eds

## Purpose

Completes 2010–2026 Economic Disclosure Statement (EDS) PDF acquisition for all post-2010 Chicago TIF private Redevelopment Agreement ordinances (`private_rda`) directly from the City Clerk eLMS API:

1. **Separate EDS attachments (`separate_eds_pdf`):** Downloads all standalone `EDS*.pdf` / `Redacted EDS*.pdf` attachments uploaded separately by the City Clerk (primarily mid-2023–2026, covering ~52 RDAs whose controlling ordinance PDF omitted the EDS).
2. **Original introduced ordinance PDFs for substitutes (`original_intro_for_substitute`):** For Substitute Ordinances (`SO...`) whose substitute PDF dropped the EDS packet filed at introduction, downloads the corresponding original introduced ordinance PDF (`O...pdf`).

Every PDF is verified against the `%PDF` file header and logged with byte size and SHA-256 checksum.

## Inputs

- `input/elms_tif_details.jsonl`, `input/elms_tif_pdf_manifest.csv` (from `tasks/download_elms_tif`)
- `input/elms_tif_matters.parquet` (from `tasks/build_elms_tif_tables`)

## Outputs

- `output/elms_eds_pdfs/` — Verified standalone EDS and original-introduction PDFs
- `output/elms_eds_pdf_manifest.csv` — Acquisition manifest keyed by `(matter_id, pdf_role, storage_id)`
