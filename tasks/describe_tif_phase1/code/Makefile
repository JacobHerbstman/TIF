SHELL = bash
include ../../shared/code/shell_functions.make

OUTPUTS = \
	desc_coverage_audit.csv \
	desc_spending_mix_by_year.csv \
	desc_spending_mix_by_alderman.csv \
	desc_legislative_delays.csv \
	desc_amendments_summary.csv \
	desc_tif_rezoning_overlap.csv \
	desc_pre2010_journals_summary.csv \
	desc_project_timelines_summary.csv \
	desc_timeline_selection_audit.csv

all: $(addprefix ../output/,$(OUTPUTS))
include ../../shared/code/generic.make

$(addprefix ../%/,$(OUTPUTS)): describe_tif_phase1.R \
	../input/elms_tif_matters.parquet \
	../input/elms_tif_actions.parquet \
	../input/elms_tif_amendment_parsed.parquet \
	../input/journal_tif_ordinances.parquet \
	../input/portal_tif_crosswalk.parquet \
	../input/tif_elms_portal_links.parquet \
	../input/tif_journal_portal_links.parquet \
	../input/tif_elms_to_journal_parent_links.parquet \
	../input/tif_rezoning_links.parquet \
	../input/tif_district_ward_overlap.parquet \
	../input/tif_project_timelines.parquet \
	../input/tif_sweeps_district_year.parquet \
	../input/chicago_alderman_terms.csv \
	../input/alderman_zoning_measures.csv \
	../input/rezoning_filings.csv | $(OOPR)
	$(R) $<

../input/elms_tif_matters.parquet ../input/elms_tif_actions.parquet: ../input/%: \
	../../build_elms_tif_tables/output/% | ../input
	ln -sf $< $@

../input/elms_tif_amendment_parsed.parquet: ../../parse_rda_amendments/output/elms_tif_amendment_parsed.parquet | ../input
	ln -sf $< $@

../input/journal_tif_ordinances.parquet: ../../parse_council_journals_tif/output/journal_tif_ordinances.parquet | ../input
	ln -sf $< $@

../input/portal_tif_crosswalk.parquet ../input/tif_elms_portal_links.parquet \
../input/tif_journal_portal_links.parquet ../input/tif_elms_to_journal_parent_links.parquet \
../input/tif_rezoning_links.parquet ../input/tif_district_ward_overlap.parquet \
../input/tif_project_timelines.parquet: ../input/%: \
	../../build_portal_tif_crosswalk/output/% | ../input
	ln -sf $< $@

../input/tif_sweeps_district_year.parquet: ../../build_tif_sweeps/output/tif_sweeps_district_year.parquet | ../input
	ln -sf $< $@

../input/chicago_alderman_terms.csv: ../../create_alderman_data/output/chicago_alderman_terms.csv | ../input
	ln -sf $< $@

../input/alderman_zoning_measures.csv ../input/rezoning_filings.csv: ../input/%: \
	../../../data_external/% | ../input
	ln -sf $< $@
