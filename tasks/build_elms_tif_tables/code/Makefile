SHELL = bash
include ../../shared/code/shell_functions.make

all: ../output/elms_tif_matters.parquet ../output/elms_tif_actions.parquet ../output/elms_tif_excluded_audit.csv
include ../../shared/code/generic.make

../%/elms_tif_matters.parquet ../%/elms_tif_actions.parquet ../%/elms_tif_excluded_audit.csv: \
	build_elms_tif_tables.R \
	../input/elms_tif_details.jsonl \
	../input/elms_tif_pdf_manifest.csv \
	../input/elms_tif_pdfs \
	../input/chicago_alderman_terms.csv | $(OOPR)
	$(R) $<

../input/elms_tif_details.jsonl: ../../download_elms_tif/output/elms_tif_details.jsonl | ../input
	ln -sf $< $@

../input/elms_tif_pdf_manifest.csv: ../../download_elms_tif/output/elms_tif_pdf_manifest.csv | ../input
	ln -sf $< $@

../input/elms_tif_pdfs: ../../download_elms_tif/output/elms_tif_pdfs | ../input
	ln -sfn $< $@

../input/chicago_alderman_terms.csv: ../../create_alderman_data/output/chicago_alderman_terms.csv | ../input
	ln -sf $< $@
