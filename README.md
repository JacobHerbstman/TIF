# Chicago TIF, RDA Amendments, Project Timelines & Sweeps (Phase 1: Descriptive Dataset)

Self-contained, reproducible R pipeline building the Phase 1 descriptive datasets for Chicago Tax Increment Financing (TIF) spending, Redevelopment Agreements (RDAs), proposed vs. actual project timelines, annual TIF surplus sweeps, legislative delays, in-flight substitutes, post-passage RDA amendments, and links to Chicago parcel-level rezoning filings across **1984–2026**.

## Tasks

1. `tasks/setup_environment/` — Recorded R and Python reporting environment (`report.py` via DuckDB).
2. `tasks/create_alderman_data/` — Aldermanic terms and monthly ward-alderman panel covering **1983–2026**, cross-validated 100% against official 1984–1998 City Council Journal roll calls.
3. `tasks/download_elms_tif/` — Full City Clerk eLMS matter index (Dec 2010–present), full `/matter/{id}` details for all TIF/RDA/IGA/SBIF matters, controlling final ordinance PDFs, and separate 2023–2026 RDA Exhibit A PDFs.
4. `tasks/build_elms_tif_tables/` — Produces `elms_tif_matters.parquet` and `elms_tif_actions.parquet` (spending channels, substitute flags, legislative timelines & lags).
5. `tasks/parse_rda_amendments/` — Full-text extraction (zero page truncation; embedded + full page-parallel OCR across primary ordinances and separate Exhibit A PDFs) and parsing of original RDAs and amendments (`elms_tif_amendment_parsed.parquet`: Section 3.01 scheduled commencement/completion dates, relative horizons, Section 4.03 caps, project budgets, jobs/affordable-unit covenants, amendment sequences, parent ordinances, addresses, PINs, change types).
6. `tasks/download_portal_tif/` — Fresh Chicago Data Portal Socrata downloads (TIF annual report projects, funded RDA/IGA master, TIF economic development incentives, itemized expenditures, Special Tax Allocation Fund 2017–2025, SBIF, TIFWorks, TIF status/eligibility, TIF district boundaries, and 2003/2015/2023 ward maps).
7. `tasks/download_portal_tif_supplemental/` — Supplemental Chicago Data Portal Socrata downloads: 1998–2014 TIF Funding Sources & Uses (`pner-h2in`, incl. surplus sweeps), 2001–2014 TIF Balances (`hz8p-ewk5`), inactive TIF district boundaries (`5eit-itsp`), TIF Investment Committee decisions (`nm3d-wkdd`), TIF Request Review (`39jp-wa43`), Job & Increment Creation (`vci7-3z5g`), and Annual Report New RDAs (`8zuz-r9gs`).
8. `tasks/download_historical_wards/` — Digitized University of Chicago Library historical Chicago ward maps (**1981, 1986, 1992, 1998**) validated to 50 wards each, giving complete **1981–2026** historical ward coverage across all 7 ward eras.
9. `tasks/download_council_journals/` — Fresh, paginated acquisition of all 594 Chicago City Council Journals of the Proceedings (1984–2010) directly from `chicityclerk.com` / City Clerk AWS S3.
10. `tasks/parse_council_journals_tif/` — Indexes all 586k pages across 1984–2010 into `journal_tif_pages.parquet` and parses discrete pre-2010 TIF passages, introductions, substitutes, RDA amendments, full Exhibit A schedules/caps, roll-call votes, Rule 14 recusals, and intro-to-passage delays (`journal_tif_ordinances.parquet`, flagging `overlaps_elms_window` on `>= 2010-12-01` to prevent double-counting).
11. `tasks/build_portal_tif_crosswalk/` — Normalizes Data Portal TIF tables across all 7 historical ward eras (exact Council inauguration effective dates, 1981–2023), flags/nullifies implausible Portal dates (`coc_date_raw` preserved), locates yearly `72uz-ikdv` annual-report payment rows to projects/single-ward TIFs, builds tightened Portal↔eLMS, Portal↔Journal, cross-era parent, and TIF↔rezoning links, and compiles `tif_project_timelines.parquet` (strict Portal COC construction completion kept completely separate from Annual Report payout closeouts, paired with Section 3.01 schedules, multi-phase flags, and verbatim evidence snippets).
12. `tasks/build_tif_sweeps/` — Harmonizes annual TIF surplus distributions ("TIF sweeps") and fund balances across **2001–2014** (`pner-h2in` + `hz8p-ewk5`; 2001–2007 sweeps explicitly `NA` as unrecorded) and **2017–2025** (`qm7s-3ctt`) into `tif_sweeps_district_year.parquet`, `tif_sweeps_ward_alderman_year.parquet`, `desc_tif_sweeps_by_year.csv` (explicit `NA` gap rows for 2015–2016 with zero hard-coded figures, discretionary active sweeps separated from expiration/termination closeouts, and dual budget-declaring vs. July-1 mayoral attribution), and `desc_tif_sweeps_by_alderman.csv`.
13. `tasks/describe_tif_phase1/` — Phase 1 strictly descriptive summary tables, timeline sample-selection audit (`desc_timeline_selection_audit.csv`), and coverage diagnostics across the full 1984–2026 TIF legislative, Portal, timelines, and sweeps datasets (no causal estimation).

## External Reference Snapshots

`data_external/` holds frozen snapshots (with SHA-256 manifest) of three already-processed parcel-level rezoning/ARO reference tables (`rezoning_filings.csv`, `rezoning_units.csv`, `aro_answers.csv`) so this repo stays 100% self-contained with zero external symlinks.

## Build

```bash
make
```
