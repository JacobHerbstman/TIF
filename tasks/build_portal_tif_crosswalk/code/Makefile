SHELL = bash
include ../../shared/code/shell_functions.make

PORTAL_INPUTS = \
	tif_funded_rda_iga_projects.csv \
	tif_economic_development_projects.csv \
	tif_annual_report_projects.csv \
	tif_sbif_grants.csv \
	tif_tifworks_grants.csv \
	tif_itemized_expenditures.csv \
	tif_status_eligibility.csv \
	tif_boundaries_historical.geojson \
	tif_boundaries_current.geojson \
	wards_2003_2015.geojson \
	wards_2015_2023.geojson \
	wards_2023_present.geojson

HIST_WARD_INPUTS = \
	wards_1981_1986.geojson \
	wards_1986_1992.geojson \
	wards_1992_1998.geojson \
	wards_1998_2003.geojson

SUPP_PORTAL_INPUTS = \
	tif_boundaries_inactive.geojson \
	tif_investment_committee_decisions.csv \
	tif_request_review.csv

EXTERNAL_INPUTS = \
	rezoning_filings.csv \
	rezoning_units.csv \
	aro_answers.csv \
	alderman_zoning_measures.csv

OUTPUTS = \
	portal_tif_crosswalk.parquet \
	tif_district_ward_overlap.parquet \
	tif_elms_portal_links.parquet \
	tif_journal_portal_links.parquet \
	tif_elms_to_journal_parent_links.parquet \
	tif_rezoning_links.parquet \
	tif_project_timelines.parquet

all: $(addprefix ../output/,$(OUTPUTS))
include ../../shared/code/generic.make

$(addprefix ../%/,$(OUTPUTS)): build_portal_tif_crosswalk.R \
	$(addprefix ../input/,$(PORTAL_INPUTS)) \
	$(addprefix ../input/,$(HIST_WARD_INPUTS)) \
	$(addprefix ../input/,$(SUPP_PORTAL_INPUTS)) \
	$(addprefix ../input/,$(EXTERNAL_INPUTS)) \
	../input/chicago_alderman_terms.csv \
	../input/elms_tif_matters.parquet \
	../input/elms_tif_amendment_parsed.parquet \
	../input/journal_tif_ordinances.parquet | $(OOPR)
	$(R) $<

$(addprefix ../input/,$(PORTAL_INPUTS)): ../input/%: ../../download_portal_tif/output/% | ../input
	ln -sf $< $@

$(addprefix ../input/,$(HIST_WARD_INPUTS)): ../input/%: ../../download_historical_wards/output/% | ../input
	ln -sf $< $@

$(addprefix ../input/,$(SUPP_PORTAL_INPUTS)): ../input/%: ../../download_portal_tif_supplemental/output/% | ../input
	ln -sf $< $@

$(addprefix ../input/,$(EXTERNAL_INPUTS)): ../input/%: ../../../data_external/% | ../input
	ln -sf $< $@

../input/chicago_alderman_terms.csv: ../../create_alderman_data/output/chicago_alderman_terms.csv | ../input
	ln -sf $< $@

../input/elms_tif_matters.parquet: ../../build_elms_tif_tables/output/elms_tif_matters.parquet | ../input
	ln -sf $< $@

../input/elms_tif_amendment_parsed.parquet: ../../parse_rda_amendments/output/elms_tif_amendment_parsed.parquet | ../input
	ln -sf $< $@

../input/journal_tif_ordinances.parquet: ../../parse_council_journals_tif/output/journal_tif_ordinances.parquet | ../input
	ln -sf $< $@
