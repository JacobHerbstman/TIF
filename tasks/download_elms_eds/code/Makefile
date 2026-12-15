SHELL = bash
include ../../shared/code/shell_functions.make

all: ../output/elms_eds_pdf_manifest.csv ../output/elms_eds_pdfs
include ../../shared/code/generic.make

../output/elms_eds_pdf_manifest.csv: download_elms_eds.R \
	../input/elms_tif_details.jsonl \
	../input/elms_tif_pdf_manifest.csv \
	../input/elms_tif_matters.parquet | $(OOPR)
	$(R) $<

../output/elms_eds_pdfs: ../output/elms_eds_pdf_manifest.csv
	@test -d $@

../input/elms_tif_details.jsonl ../input/elms_tif_pdf_manifest.csv: ../input/%: \
	../../download_elms_tif/output/% | ../input
	ln -sf $< $@

../input/elms_tif_matters.parquet: ../../build_elms_tif_tables/output/elms_tif_matters.parquet | ../input
	ln -sf $< $@
