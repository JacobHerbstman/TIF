# download_portal_tif

## Purpose

Downloads fresh snapshots of Chicago Data Portal (Socrata) datasets for TIF spending, RDAs/IGAs, SBIF/TIFWorks grants, TIF district status and boundaries, and historical Chicago ward boundaries (2003–present).

## Inputs

- Chicago Data Portal Socrata API (`https://data.cityofchicago.org/resource/<dataset_id>`)

## Outputs

- `output/tif_annual_report_projects.csv` (`72uz-ikdv`)
- `output/tif_funded_rda_iga_projects.csv` (`mex4-ppfc`)
- `output/tif_economic_development_projects.csv` (`iekz-rtng`)
- `output/tif_itemized_expenditures.csv` (`umwj-yc4m`)
- `output/tif_special_tax_allocation_fund.csv` (`qm7s-3ctt`)
- `output/tif_sbif_grants.csv` (`etqr-sz5x`)
- `output/tif_tifworks_grants.csv` (`v7gx-e2v6`)
- `output/tif_status_eligibility.csv` (`3qsz-jemf`)
- `output/tif_boundaries_historical.geojson` (`2xxm-9stc`)
- `output/tif_boundaries_current.geojson` (`eejr-xtfb`)
- `output/wards_2003_2015.geojson` (`72b6-8fe8`, underlying dataset for `xt4z-bnwh`)
- `output/wards_2015_2023.geojson` (`k9yb-bpqx`, underlying dataset for `sp34-6z76`)
- `output/wards_2023_present.geojson` (`p293-wvbd`)
- `output/portal_tif_downloads.csv` (provenance manifest with URLs, row counts, bytes, SHA-256, retrieval date)
