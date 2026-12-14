# download_elms_tif

## Purpose

Acquires a fresh, reproducible snapshot of Chicago City Council legislation from the City Clerk's eLMS REST API (`https://api.chicityclerkelms.chicago.gov/`):

1. Full monthly matter index from 2010-01 through 2026-12 (`download_elms_matter_index.R`).
2. Full `/matter/{matterId}` JSON records (including `actions`, `sponsors`, `attachments`, `matterCategory`, `originalRecordNumber`, `supersededBy`, `relations`) for all TIF-relevant matters selected via both `matterCategory` and title/shortTitle keyword union (`download_elms_tif_details.R`).
3. Controlling ordinance PDFs (`SO...` if present, else `O...`, skipping `EDS_Redacted.pdf` and standalone exhibits on first pass) for TIF/RDA/IGA/SBIF ordinances (`download_elms_tif_pdfs.R`).

## Inputs

- Public Chicago City Clerk eLMS REST API (`https://api.chicityclerkelms.chicago.gov/`)

## Outputs

- `output/elms_matter_index.jsonl`
- `output/elms_matter_index_requests.csv`
- `output/elms_tif_details.jsonl`
- `output/elms_tif_detail_requests.csv`
- `output/elms_tif_pdf_manifest.csv`
- `output/elms_tif_pdfs/` (downloaded controlling ordinance PDFs; isolated subfolder justified by ~1,000 raw binary PDF files)
