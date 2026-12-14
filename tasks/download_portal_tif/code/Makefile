SHELL = bash
include ../../shared/code/shell_functions.make

PORTAL_FILES = \
	tif_annual_report_projects.csv \
	tif_funded_rda_iga_projects.csv \
	tif_economic_development_projects.csv \
	tif_itemized_expenditures.csv \
	tif_special_tax_allocation_fund.csv \
	tif_sbif_grants.csv \
	tif_tifworks_grants.csv \
	tif_status_eligibility.csv \
	tif_boundaries_historical.geojson \
	tif_boundaries_current.geojson \
	wards_2003_2015.geojson \
	wards_2015_2023.geojson \
	wards_2023_present.geojson \
	portal_tif_downloads.csv

all: $(addprefix ../output/,$(PORTAL_FILES))
include ../../shared/code/generic.make

$(addprefix ../%/,$(PORTAL_FILES)): download_portal_tif.R | ../output ../report ../temp
	$(R) $<
