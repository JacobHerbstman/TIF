# download_building_permits

## Purpose

Fresh, self-contained acquisition of the complete City of Chicago Building Permits dataset (`ydr8-5enu`, 2006–present) directly from the Chicago Data Portal Socrata API. Verifies exact row count against Socrata `count(*)`, normalizes permit dates, reported construction costs, Chicago street addresses, 10-digit PIN lists, and all 15 contact slots (General Contractor, Owner, Architect, trade contractors), and writes a compact Parquet table + SHA-256 download manifest.

## Outputs

- `output/chicago_building_permits.parquet` — 1 row per `permit_id` across all Chicago building permits (2006–present)
- `output/building_permits_download_manifest.csv` — Acquisition audit log (URL, expected vs. received row counts, byte size, SHA-256, date range)
