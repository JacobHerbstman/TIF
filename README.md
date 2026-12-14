# Chicago TIF, RDA Amendments & Aldermanic Discretion (Phase 1: Descriptive Dataset)

Self-contained, reproducible R pipeline building the Phase 1 descriptive datasets for Chicago Tax Increment Financing (TIF) spending, Redevelopment Agreements (RDAs), legislative delays, in-flight substitutes, post-passage RDA amendments, and links to Chicago parcel-level rezoning filings.

## Tasks

1. `tasks/setup_environment/` — Recorded R and Python reporting environment (`report.py` via DuckDB).
2. `tasks/create_alderman_data/` — Aldermanic terms and monthly ward-alderman panel (1998–2026).
3. `tasks/download_elms_tif/` — Full City Clerk eLMS matter index (2010–present), full `/matter/{id}` details for all TIF/RDA/IGA/SBIF matters, and controlling final ordinance PDFs.
4. `tasks/build_elms_tif_tables/` — Produces `elms_tif_matters.parquet` and `elms_tif_actions.parquet` (spending channels, substitute flags, legislative timelines & lags).
5. `tasks/parse_rda_amendments/` — Parses controlling ordinance recitals into `elms_tif_amendment_parsed.parquet` (amendment sequences, parent ordinances, addresses, PINs, change types, caps, deadlines).
6. `tasks/download_portal_tif/` — Fresh Chicago Data Portal Socrata downloads (TIF annual report projects, funded RDA/IGA master, TIF economic development incentives, itemized expenditures, SBIF, TIFWorks, TIF status/eligibility, TIF district boundaries, and historical ward boundaries).
7. `tasks/build_portal_tif_crosswalk/` — Normalizes Data Portal TIF tables and builds `portal_tif_crosswalk.parquet` with historical ward/alderman assignments and links to eLMS and rezoning filings.
8. `tasks/download_council_journals/` — Fresh, paginated acquisition of all 594 Chicago City Council Journals of the Proceedings (1984–2010) directly from `chicityclerk.com` / City Clerk AWS S3.
9. `tasks/parse_council_journals_tif/` — Indexes all 586k pages across 1984–2010 into one compact TIF page cache (`journal_tif_pages.parquet`) and parses discrete pre-2010 TIF passages, introductions, substitutes, RDA amendments, roll-call votes, Rule 14 recusals, and intro-to-passage delays (`journal_tif_ordinances.parquet`).
10. `tasks/describe_tif_phase1/` — Phase 1 descriptive summary tables and audit diagnostics across the full 1984–2026 TIF legislative and Portal dataset (strictly descriptive; no causal estimation).

## External Reference Snapshots

`data_external/` holds frozen snapshots (with SHA-256 manifest) of four already-processed rezoning/ARO/alderman-strictness tables from Jacob Herbstman's sibling Chicago zoning repositories so this repo stays 100% self-contained with zero external symlinks.

## Build

```bash
make
```
