# build_portal_tif_crosswalk

## Purpose

Normalizes Chicago Data Portal TIF datasets (`72uz-ikdv` Annual Report Projects, `mex4-ppfc` Funded RDA & IGA Projects, `iekz-rtng` Economic Development TIF Projects, `etqr-sz5x` SBIF Grants, `v7gx-e2v6` TIFWorks Grants, `umwj-yc4m` Itemized Expenditures, `3qsz-jemf` TIF Status & Eligibility, and TIF/ward boundaries) into a unified crosswalk table (`portal_tif_crosswalk.parquet`) with standardized link keys (`tif_district`, `developer_entity`, `ordinance_date`, `address`, `pin`, `ward`, `alderman`) ready to join to both `elms_tif_matters.parquet` and Chicago parcel-level rezoning filings.

Explicitly distinguishes parcel/site-level projects cleanly assignable to a single historical ward/alderman from district-wide actions spanning multiple wards (`is_district_level`).

## Inputs

- Chicago Data Portal TIF & ward boundary outputs from `tasks/download_portal_tif`
- Alderman terms from `tasks/create_alderman_data`
- `elms_tif_matters.parquet` from `tasks/build_elms_tif_tables`
- `elms_tif_amendment_parsed.parquet` from `tasks/parse_rda_amendments`
- Self-contained external rezoning/ARO snapshots from `data_external/`

## Outputs

- `output/portal_tif_crosswalk.parquet`
- `output/tif_district_ward_overlap.parquet`
- `output/tif_elms_portal_links.parquet`
- `output/tif_rezoning_links.parquet`
