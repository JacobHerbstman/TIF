SHELL = bash
include ../../shared/code/shell_functions.make

all: ../output/elms_matter_index.jsonl ../output/elms_matter_index_requests.csv \
	../output/elms_tif_details.jsonl ../output/elms_tif_detail_requests.csv \
	../output/elms_tif_pdf_manifest.csv ../output/elms_tif_pdfs \
	../output/elms_rda_exhibit_manifest.csv ../output/elms_rda_exhibits
include ../../shared/code/generic.make

../%/elms_matter_index.jsonl ../%/elms_matter_index_requests.csv: download_elms_matter_index.R | $(OOPR)
	$(R) $<

../%/elms_tif_details.jsonl ../%/elms_tif_detail_requests.csv: download_elms_tif_details.R \
	../output/elms_matter_index.jsonl | $(OOPR)
	$(R) $<

../output/elms_tif_pdf_manifest.csv: download_elms_tif_pdfs.R \
	../output/elms_tif_details.jsonl | $(OOPR)
	$(R) $<

../output/elms_tif_pdfs: ../output/elms_tif_pdf_manifest.csv
	touch $@

../output/elms_rda_exhibit_manifest.csv: download_elms_rda_exhibits.R \
	../output/elms_tif_details.jsonl ../output/elms_tif_pdf_manifest.csv | $(OOPR)
	$(R) $<

../output/elms_rda_exhibits: ../output/elms_rda_exhibit_manifest.csv
	touch $@
