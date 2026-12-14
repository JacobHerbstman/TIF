# describe_tif_phase1

## Purpose

Produces strictly descriptive Phase 1 audit tables and summary statistics covering the full 1984–2026 Chicago TIF dataset:

1. Master coverage & match-rate audit across eLMS, full-text RDA parser, Portal, 1981–2023 historical ward maps, 1984–2010 Council Journals (excluding Dec 2010 overlap), located annual-report yearly payments, project timelines, and annual TIF sweeps (`desc_coverage_audit.csv`).
2. TIF spending mix by channel (`private_rda`, `public_iga`, `sbif`, `tifworks`, `tif_admin_or_plan`) across years (`desc_spending_mix_by_year.csv`) and aldermen (`desc_spending_mix_by_alderman.csv`, including 2017–2025 located actual yearly cash disbursements).
3. Legislative delays from introduction to Finance Committee to final passage (`desc_legislative_delays.csv`).
4. In-flight substitutes (`SO`), post-passage RDA amendments/restatements, and TIF district/plan extensions (`desc_amendments_summary.csv`).
5. Match rates and descriptive comparisons for projects appearing in both TIF and rezoning datasets (`desc_tif_rezoning_overlap.csv`).
6. Pre-2010 Council Journals summary strictly excluding Dec 2010 eLMS overlap (`desc_pre2010_journals_summary.csv`).
7. Proposed vs. actual project completion timelines by era and channel (`desc_project_timelines_summary.csv`) and private-RDA timeline sample-selection diagnostics (`desc_timeline_selection_audit.csv`).

## Inputs

- `input/elms_tif_matters.parquet`, `input/elms_tif_actions.parquet` (from `tasks/build_elms_tif_tables`)
- `input/elms_tif_amendment_parsed.parquet` (from `tasks/parse_rda_amendments`)
- `input/journal_tif_ordinances.parquet` (from `tasks/parse_council_journals_tif`)
- `input/portal_tif_crosswalk.parquet`, `input/tif_elms_portal_links.parquet`, `input/tif_journal_portal_links.parquet`, `input/tif_elms_to_journal_parent_links.parquet`, `input/tif_rezoning_links.parquet`, `input/tif_district_ward_overlap.parquet`, `input/tif_project_timelines.parquet` (from `tasks/build_portal_tif_crosswalk`)
- `input/tif_sweeps_district_year.parquet` (from `tasks/build_tif_sweeps`)
- `input/chicago_alderman_terms.csv` (from `tasks/create_alderman_data`)
- `input/alderman_zoning_measures.csv`, `input/rezoning_filings.csv` (from `data_external/`)

## Outputs

- `output/desc_coverage_audit.csv`
- `output/desc_spending_mix_by_year.csv`
- `output/desc_spending_mix_by_alderman.csv`
- `output/desc_legislative_delays.csv`
- `output/desc_amendments_summary.csv`
- `output/desc_tif_rezoning_overlap.csv`
- `output/desc_pre2010_journals_summary.csv`
- `output/desc_project_timelines_summary.csv`
- `output/desc_timeline_selection_audit.csv`
