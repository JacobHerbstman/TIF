# download_historical_wards

Downloads digitized historical Chicago ward boundary maps (1981, 1986, 1992, 1998) from the University of Chicago Library Map Collection ArcGIS Feature Services (`ppFhFO7kjyIF441C`), validates all 50 ward polygons (`1..50`) in each era, and saves normalized GeoJSONs plus a SHA-256 provenance manifest.

## Outputs
- `../output/wards_1981_1986.geojson` — 1981 ward map (in effect through April 1986 court-ordered remap)
- `../output/wards_1986_1992.geojson` — 1986 ward map (in effect May 1986 – March 1992)
- `../output/wards_1992_1998.geojson` — 1992 ward map (in effect March 1992 – 1998 litigation adjustments)
- `../output/wards_1998_2003.geojson` — 1998 ward map (in effect 1998 – May 2003)
- `../output/historical_ward_downloads.csv` — URL, feature count, ward coverage, bytes, and SHA-256 checksums
