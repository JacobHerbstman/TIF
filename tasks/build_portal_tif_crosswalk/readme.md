# build_portal_tif_crosswalk

## Purpose

Normalizes Chicago Data Portal TIF datasets across all 7 historical Chicago ward eras (**1981, 1986, 1992, 1998, 2003, 2015, 2023**, using exact Council inauguration dates plus the Apr 1986 *Ketchum v. Byrne* special-election refinement), locates `72uz-ikdv` yearly site-level payment rows to located projects or single-ward TIF districts (separating multi-ward CTA transit corridors as `multi_ward_transit_corridor`), builds Portal↔eLMS, Portal↔Journal, cross-era parent, and TIF↔rezoning links, and compiles `tif_project_timelines.parquet` comparing proposed RDA Section 3.01 schedules against strict Portal Certificate of Completion dates (keeping Annual Report payout-closeout transitions in separate `payout_closeout_*` columns) across 1984–2026.

## Inputs

- Chicago Data Portal TIF & 2003/2015/2023 ward boundary outputs from `tasks/download_portal_tif`
- Pre-2003 historical Chicago ward maps (1981, 1986, 1992, 1998) from `tasks/download_historical_wards`
- Inactive TIF boundaries (`5eit-itsp`), TIC decisions (`nm3d-wkdd`), and TIF Request Review (`39jp-wa43`) from `tasks/download_portal_tif_supplemental`
- 1983–2026 alderman terms from `tasks/create_alderman_data`
- `elms_tif_matters.parquet` (`build_elms_tif_tables`), `elms_tif_amendment_parsed.parquet` (`parse_rda_amendments`), and `journal_tif_ordinances.parquet` (`parse_council_journals_tif`)
- Self-contained external rezoning/ARO/alderman-strictness snapshots from `data_external/`

## Outputs

- `output/portal_tif_crosswalk.parquet`
- `output/tif_district_ward_overlap.parquet`
- `output/tif_elms_portal_links.parquet`
- `output/tif_journal_portal_links.parquet`
- `output/tif_elms_to_journal_parent_links.parquet`
- `output/tif_rezoning_links.parquet`
- `output/tif_project_timelines.parquet`
