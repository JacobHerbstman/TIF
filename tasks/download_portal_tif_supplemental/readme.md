# download_portal_tif_supplemental

Downloads supplemental historical Chicago Data Portal (Socrata) TIF datasets covering 1998–2014 TIF surplus sweeps & fund balances, inactive TIF district boundaries, TIF Investment Committee / Request Review proposal records, and RDA job/increment outcomes. Kept separate from `download_portal_tif` so upstream tables never re-download unnecessarily.

## Outputs
- `../output/tif_funding_sources_uses_1998_2014.csv` (`pner-h2in`) — 1998–2014 revenues, expenditures, transfers, and `Distributions to Taxing Districts` (TIF sweeps)
- `../output/tif_balances_2001_2014.csv` (`hz8p-ewk5`) — 2001–2014 Beginning and Ending TIF fund balances
- `../output/tif_boundaries_inactive.geojson` (`5eit-itsp`) — 86 inactive/terminated historical TIF district polygons
- `../output/tif_investment_committee_decisions.csv` (`nm3d-wkdd`) — Historical TIF Investment Committee proposal dates and decisions
- `../output/tif_request_review.csv` (`39jp-wa43`) — TIF Request Review submission dates, requests, and Approved/Rejected status
- `../output/tif_job_increment_creation.csv` (`vci7-3z5g`) — Projected vs. actual jobs and increment by RDA
- `../output/tif_annual_report_new_rdas.csv` (`8zuz-r9gs`) — Annual report new Redevelopment Agreements
- `../output/portal_tif_supplemental_downloads.csv` — SHA-256 and exact `count(*)` provenance manifest
