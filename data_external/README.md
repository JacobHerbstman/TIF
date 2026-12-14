# External Reference Snapshots (`data_external/`)

To keep this repository self-contained and reproducible with zero symlinks to other projects while avoiding re-running the upstream 25-task rezoning/OCR/ARO pipeline, this directory holds frozen snapshots of four already-processed reference datasets from Jacob Herbstman's sibling Chicago housing/zoning projects:

1. `rezoning_filings.csv` — Master Chicago zoning map amendment dataset (1990–Sep 2026; 16,963 filings with coordinates, wards, aldermen, PD numbers, outcomes, delays, and refiling chains), from `aldermanic_privilege_donations_akm/tasks/assemble_rezoning_filings/output/`.
2. `alderman_zoning_measures.csv` — Alderman-level zoning strictness measures (115 aldermen: stall effects, delay effects, downzoning rates), from `aldermanic_privilege_donations_akm/tasks/estimate_alderman_zoning_measures/output/`.
3. `rezoning_units.csv` — Dwelling unit counts for eLMS zoning map amendments (5,402 matters), from `aro_housing/tasks/extract_planned_development_units/output/`.
4. `aro_answers.csv` — Affordable Requirements Ordinance (ARO) applicability answers from zoning application forms (5,187 matters), from `aro_housing/tasks/read_aro_answers/output/`.

Exact source repositories, git commits, byte sizes, and SHA-256 checksums are recorded in `manifest.csv`. All TIF-specific data (eLMS matters/actions/ordinance PDFs, Chicago Data Portal TIF/SBIF/TIFWorks/ward/district-boundary datasets, and alderman tenure tables) are acquired and built fresh inside `tasks/`.
