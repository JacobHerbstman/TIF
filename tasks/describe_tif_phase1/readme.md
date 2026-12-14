# describe_tif_phase1

## Purpose

Produces strictly descriptive Phase 1 audit tables and summary statistics covering:

1. TIF spending mix by channel (`private_rda`, `public_iga`, `sbif`, `tifworks`, `tif_admin_or_plan`) across wards, aldermen, and time (including aldermanic transitions).
2. Legislative delays from introduction to Finance Committee to final passage, and alignment with CDC, COC, and linked rezoning approval dates.
3. Rates and types of in-flight substitutes (`SO`), post-passage RDA amendments/restatements, and TIF district/plan extensions by alderman and over time.
4. Match rates, sample sizes, and descriptive comparisons (affordable units, ARO status, PD status, alderman zoning strictness) for projects appearing in both TIF and rezoning datasets.

## Inputs

- `input/elms_tif_matters.parquet`
- `input/elms_tif_actions.parquet`
- `input/elms_tif_amendment_parsed.parquet`
- `input/portal_tif_crosswalk.parquet`
- `input/tif_elms_portal_links.parquet`
- `input/tif_rezoning_links.parquet`
- `input/tif_district_ward_overlap.parquet`
- `input/chicago_alderman_terms.csv`
- `input/alderman_zoning_measures.csv`
- `input/rezoning_filings.csv`

## Outputs

- `output/desc_coverage_audit.csv`
- `output/desc_spending_mix_by_alderman.csv`
- `output/desc_spending_mix_by_year.csv`
- `output/desc_legislative_delays.csv`
- `output/desc_amendments_by_alderman.csv`
- `output/desc_tif_rezoning_overlap.csv`
