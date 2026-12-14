SHELL = bash
include ../../shared/code/shell_functions.make

OUTPUTS = \
	tif_sweeps_district_year.parquet \
	tif_sweeps_ward_alderman_year.parquet \
	desc_tif_sweeps_by_year.csv \
	desc_tif_sweeps_by_alderman.csv

all: $(addprefix ../output/,$(OUTPUTS))
include ../../shared/code/generic.make

$(addprefix ../%/,$(OUTPUTS)): build_tif_sweeps.R \
	../input/tif_funding_sources_uses_1998_2014.csv \
	../input/tif_balances_2001_2014.csv \
	../input/tif_special_tax_allocation_fund.csv \
	../input/tif_status_eligibility.csv \
	../input/tif_boundaries_inactive.geojson \
	../input/tif_district_ward_overlap.parquet \
	../input/chicago_alderman_terms.csv \
	../input/alderman_zoning_measures.csv | $(OOPR)
	$(R) $<

../input/tif_funding_sources_uses_1998_2014.csv: ../../download_portal_tif_supplemental/output/tif_funding_sources_uses_1998_2014.csv | ../input
	ln -sf $< $@

../input/tif_balances_2001_2014.csv: ../../download_portal_tif_supplemental/output/tif_balances_2001_2014.csv | ../input
	ln -sf $< $@

../input/tif_special_tax_allocation_fund.csv: ../../download_portal_tif/output/tif_special_tax_allocation_fund.csv | ../input
	ln -sf $< $@

../input/tif_status_eligibility.csv: ../../download_portal_tif/output/tif_status_eligibility.csv | ../input
	ln -sf $< $@

../input/tif_boundaries_inactive.geojson: ../../download_portal_tif_supplemental/output/tif_boundaries_inactive.geojson | ../input
	ln -sf $< $@

../input/tif_district_ward_overlap.parquet: ../../build_portal_tif_crosswalk/output/tif_district_ward_overlap.parquet | ../input
	ln -sf $< $@

../input/chicago_alderman_terms.csv: ../../create_alderman_data/output/chicago_alderman_terms.csv | ../input
	ln -sf $< $@

../input/alderman_zoning_measures.csv: ../../../data_external/alderman_zoning_measures.csv | ../input
	ln -sf $< $@
