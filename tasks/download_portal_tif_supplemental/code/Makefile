SHELL = bash
include ../../shared/code/shell_functions.make

SUPP_FILES = \
	tif_funding_sources_uses_1998_2014.csv \
	tif_balances_2001_2014.csv \
	tif_boundaries_inactive.geojson \
	tif_investment_committee_decisions.csv \
	tif_request_review.csv \
	tif_job_increment_creation.csv \
	tif_annual_report_new_rdas.csv \
	portal_tif_supplemental_downloads.csv

all: $(addprefix ../output/,$(SUPP_FILES))
include ../../shared/code/generic.make

$(addprefix ../%/,$(SUPP_FILES)): download_portal_tif_supplemental.R | ../output ../report ../temp
	$(R) $<
