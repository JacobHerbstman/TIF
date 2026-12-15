SHELL = bash
include ../../shared/code/shell_functions.make

OUTPUTS = \
	tif_building_permit_links.parquet \
	tif_project_permit_sanity.parquet \
	desc_permit_sanity_checks.csv

all: $(addprefix ../output/,$(OUTPUTS))
include ../../shared/code/generic.make

$(addprefix ../%/,$(OUTPUTS)): link_tif_building_permits.R \
	../input/tif_project_timelines.parquet \
	../input/tif_elms_portal_links.parquet \
	../input/elms_tif_amendment_parsed.parquet \
	../input/chicago_building_permits.parquet | $(OOPR)
	$(R) $<

../input/tif_project_timelines.parquet ../input/tif_elms_portal_links.parquet: ../input/%: \
	../../build_portal_tif_crosswalk/output/% | ../input
	ln -sf $< $@

../input/elms_tif_amendment_parsed.parquet: ../../parse_rda_amendments/output/elms_tif_amendment_parsed.parquet | ../input
	ln -sf $< $@

../input/chicago_building_permits.parquet: ../../download_building_permits/output/chicago_building_permits.parquet | ../input
	ln -sf $< $@
