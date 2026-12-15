# link_tif_building_permits

## Purpose

Links all 749 unique Chicago TIF projects (`tif_project_timelines.parquet`, enriched with RDA PDF parcel PINs and multi-address lists from `elms_tif_amendment_parsed.parquet`) to the fresh 2006–present City of Chicago Building Permits dataset (`chicago_building_permits.parquet`), and runs construction-activity sanity checks:

1. **Missing-COC Sanity Check:** Among post-2006 private RDAs without a Portal Certificate of Completion (`coc_date`), separates projects that pulled major New Construction / Renovation permits (and/or show Annual Report payout completion) from projects with minor/demo permits only or zero permits on file.
2. **Pre-Approval & Construction-Start Timing:** Compares `application_start_date` and `issue_date` of major construction permits against Council passage dates (`pulled_major_permit_before_council`) and RDA Section 3.01 scheduled commencement dates (`days_start_vs_sched_commencement`), and decomposes total elapsed time into pre-construction wait (`council_passed -> first_major_permit`) vs. physical build duration (`first_major_permit -> coc_date`).
3. **Permit Reported Cost & General Contractors:** Compares reported permit construction costs against RDA project budgets and extracts actual permitting General Contractors, Architects, and Owners.

## Inputs

- `input/tif_project_timelines.parquet`, `input/tif_elms_portal_links.parquet` (from `tasks/build_portal_tif_crosswalk`)
- `input/elms_tif_amendment_parsed.parquet` (from `tasks/parse_rda_amendments`)
- `input/chicago_building_permits.parquet` (from `tasks/download_building_permits`)

## Outputs

- `output/tif_building_permit_links.parquet` — 1 row per matched `(portal_record_id, permit_id)` with transparent `match_tier` (`pin_exact`, `address_segment_overlap`, `spatial_within_35m_fallback`)
- `output/tif_project_permit_sanity.parquet` — 1 row per unique TIF project (749 rows) with permit counts, costs, start-date comparisons, missing-COC diagnosis, and General Contractors
- `output/desc_permit_sanity_checks.csv` — Summary audit of all Building Permit sanity checks
