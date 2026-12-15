SHELL = bash
include ../../shared/code/shell_functions.make

PARSED_OUTPUTS = \
	rda_eds_filings.parquet \
	rda_eds_owners.parquet \
	rda_eds_retained_parties.parquet \
	rda_eds_general_contractors.parquet \
	desc_eds_coverage_audit.csv

STD_OUTPUTS = \
	rda_eds_entities_standardized.parquet \
	rda_eds_deal_network.parquet \
	desc_eds_network_summary.csv

CROSSWALK_INPUTS = \
	portal_tif_crosswalk.parquet \
	tif_elms_portal_links.parquet \
	tif_project_timelines.parquet

all: ../output/elms_eds_layout_text.parquet $(addprefix ../output/,$(PARSED_OUTPUTS)) $(addprefix ../output/,$(STD_OUTPUTS))
include ../../shared/code/generic.make

../output/elms_eds_layout_text.parquet: extract_eds_layout_text.R \
	../input/elms_tif_matters.parquet \
	../input/elms_tif_pdf_manifest.csv \
	../input/elms_tif_pdfs \
	../input/elms_eds_pdf_manifest.csv \
	../input/elms_eds_pdfs \
	../input/elms_rda_pdf_text.parquet | $(OOPR)
	$(R) $<

$(addprefix ../%/,$(PARSED_OUTPUTS)): parse_rda_eds.R \
	../output/elms_eds_layout_text.parquet \
	../input/elms_tif_matters.parquet \
	../input/elms_tif_amendment_parsed.parquet \
	../input/elms_rda_pdf_text.parquet | $(OOPR)
	$(R) $<

$(addprefix ../%/,$(STD_OUTPUTS)): standardize_eds_entities.R \
	$(addprefix ../output/,$(PARSED_OUTPUTS)) \
	../input/elms_tif_matters.parquet \
	../input/elms_tif_amendment_parsed.parquet \
	$(addprefix ../input/,$(CROSSWALK_INPUTS)) | $(OOPR)
	$(R) $<

../input/elms_tif_matters.parquet: ../../build_elms_tif_tables/output/elms_tif_matters.parquet | ../input
	ln -sf $< $@

../input/elms_tif_pdf_manifest.csv: ../../download_elms_tif/output/elms_tif_pdf_manifest.csv | ../input
	ln -sf $< $@

../input/elms_tif_pdfs: ../../download_elms_tif/output/elms_tif_pdfs | ../input
	ln -sfn $< $@

../input/elms_eds_pdf_manifest.csv: ../../download_elms_eds/output/elms_eds_pdf_manifest.csv | ../input
	ln -sf $< $@

../input/elms_eds_pdfs: ../../download_elms_eds/output/elms_eds_pdfs | ../input
	ln -sfn $< $@

../input/elms_rda_pdf_text.parquet ../input/elms_tif_amendment_parsed.parquet: ../input/%: \
	../../parse_rda_amendments/output/% | ../input
	ln -sf $< $@

$(addprefix ../input/,$(CROSSWALK_INPUTS)): ../input/%: ../../build_portal_tif_crosswalk/output/% | ../input
	ln -sf $< $@
