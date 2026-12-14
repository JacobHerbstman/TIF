# build_tif_sweeps

Builds a harmonized district-year and ward/alderman-year panel of Chicago annual TIF surplus distributions ("TIF sweeps") and fund balances from official Chicago Data Portal Socrata sources, joined to contemporaneous historical ward maps (inauguration-effective eras: 1998, 2003, 2015, 2023) and Chicago aldermen (1983–2026).

## Institutional Safeguards & Data Coverage
- **2001–2007 (`balances_only_sweeps_not_recorded`):** `pner-h2in` contains zero `Distributions to Taxing Districts` rows in 2001–2007 (fund balances and revenues only). Sweep columns are explicitly `NA` — never coded as `0` or `"complete"`.
- **2008–2010 (`pre_systematic_sweeps_sparse_reporting`):** `pner-h2in` contains sparse pre-systematic distribution records (1 row in 2008 = `$0`; 1 row in 2009 = `$76,395`; 0 rows in 2010), flagged separately from the systematic 2011+ panel.
- **2011–2014 (`complete_portal_district_panel`):** Harmonized from `pner-h2in` (*TIF Funding Sources and Uses by TIF, Fiscal Year, and Type - 1998-2014*, flipping negative `Distributions to Taxing Districts` outflows to positive dollars swept) and `hz8p-ewk5` (*TIF Balances by Fiscal Year - 2001-2014*).
- **2015–2016 (`missing_portal_gap_2015_2016`):** Explicitly retained as `NA` gap rows in `desc_tif_sweeps_by_year.csv` with **zero hard-coded totals** (`pner-h2in` ends at FY 2014; `qm7s-3ctt` begins at FY 2017; individual `chicago.gov/content/dam/.../15reports` and `16reports` PDFs return Akamai HTTP 403 to automated HTTP clients).
- **2017–2025 (`complete_portal_district_panel`):** Direct from `qm7s-3ctt` (*TIF Annual Report - Analysis of Special Tax Allocation Fund*, `distribution_of_surplus`, `property_tax_increment_current`, `fund_balance`, `amount_designated_project_costs`, `surplus_deficit`).
- **Discretionary Active-TIF Sweeps vs. Expiration/Termination Closeouts:** Separates `discretionary_active_tif_sweep` from `expiration_or_termination_full_closeout` (`ending_balance <= $1,000` and `>= 99%` distributed, cleanly avoiding false closeouts on 35-year extended active TIFs like Kinzie) and `final_year_expiring_partial_distribution` (2012–2014).
- **Dual Mayoral Attribution:** Preserves both `mayor_declaring_budget` (reflecting Chicago's fall $t-1$ budget cycle: FY2011 = Daley/Emanuel transition, FY2012–FY2019 = Emanuel, FY2020–FY2023 = Lightfoot, FY2024–FY2025 = Johnson) and `mayor_in_office_july1`.

## Outputs
- `../output/tif_sweeps_district_year.parquet` — 1 row per `(tif_number, report_year)`
- `../output/tif_sweeps_ward_alderman_year.parquet` — 1 row per `(ward, report_year)` with both area-share apportioned and single-ward-TIF-only discretionary/total sweeps
- `../output/desc_tif_sweeps_by_year.csv` — Annual citywide total, discretionary active, and expiration closeout distributions across mayoral budgets
- `../output/desc_tif_sweeps_by_alderman.csv` — Alderman-level summary of discretionary TIF sweeps, closeouts, fund balances, and sweep intensity (2011–2014 & 2017–2025)
