# build_elms_tif_tables

## Purpose

Transforms the raw eLMS JSONL detail records for TIF-related City Council matters into two clean Parquet tables:

1. `elms_tif_matters.parquet` (1 row per `matter_id`): core legislative metadata, substitute flags (`SO`, `originalRecordNumber`, `supersededBy`, substitute attachments), sponsor/ward/alderman assignment, explicit spending-channel classification (`private_rda`, `public_iga`, `sbif`, `tif_admin_or_plan`, plus non-TIF exclusions audited separately), separate amendment-type indicators (in-flight substitute vs. post-passage RDA amendment vs. TIF district/plan extension), and summary legislative lags.
2. `elms_tif_actions.parquet` (long table keyed by `matter_id`, `action_seq`): complete legislative history (introduction, committee referral, deferral/re-referral, committee recommendation, Council passage/failure) for measuring exact legislative delays.

## Inputs

- `input/elms_tif_details.jsonl` (symlinked from `../../download_elms_tif/output/elms_tif_details.jsonl`)
- `input/elms_tif_pdf_manifest.csv` and `input/elms_tif_pdfs/` (symlinked from `../../download_elms_tif/output/`)
- `input/chicago_alderman_terms.csv` (symlinked from `../../create_alderman_data/output/chicago_alderman_terms.csv`)

## Outputs

- `output/elms_tif_matters.parquet`
- `output/elms_tif_actions.parquet`
- `output/elms_tif_excluded_audit.csv` (non-TIF matters captured by broad IGA / amended-and-restated selection rules, retained for auditability)
