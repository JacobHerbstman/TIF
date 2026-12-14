# build_tif_sweeps

Builds a harmonized district-year and ward/alderman-year panel of Chicago annual TIF surplus distributions ("TIF sweeps") from official Chicago Data Portal Socrata sources, joined to contemporaneous historical ward maps (1998, 2003, 2015, 2023) and Chicago aldermen (1983–2026).

## Data Coverage & Explicit Gap Note
- **2001–2014:** Harmonized from `pner-h2in` (*TIF Funding Sources and Uses by TIF, Fiscal Year, and Type - 1998-2014*, where `type == "Distributions to Taxing Districts"` records annual surplus distributions as negative cash outflows, normalized here to positive dollars swept) and `hz8p-ewk5` (*TIF Balances by Fiscal Year - 2001-2014*).
- **2015–2016:** Explicitly flagged as a 2-year machine-readable gap (`pner-h2in` ends at FY 2014; `qm7s-3ctt` begins at FY 2017; individual `chicago.gov/content/dam/.../15reports` and `16reports` PDFs return Akamai HTTP 403 to automated HTTP clients). Official City of Chicago TIF Program Guide citywide totals (`2015: $84,390,765`; `2016: $113,163,520`) are documented in `desc_tif_sweeps_by_year.csv`.
- **2017–2025:** Direct from `qm7s-3ctt` (*TIF Annual Report - Analysis of Special Tax Allocation Fund*, `distribution_of_surplus`, `property_tax_increment_current`, `fund_balance`, `amount_designated_project_costs`, `surplus_deficit`).

## Outputs
- `../output/tif_sweeps_district_year.parquet` — 1 row per `(tif_number, report_year)`
- `../output/tif_sweeps_ward_alderman_year.parquet` — 1 row per `(ward, report_year)` with both area-share apportioned totals and single-ward-TIF-only totals
- `../output/desc_tif_sweeps_by_year.csv` — Annual citywide sweep totals & sweep rates across mayoral eras
- `../output/desc_tif_sweeps_by_alderman.csv` — Alderman-level summary of TIF sweeps, fund balances, and sweep intensity
