SHELL = bash
include ../../shared/code/shell_functions.make

all: ../output/elms_matter_index.jsonl ../output/elms_matter_index_requests.csv \
	../output/elms_tif_details.jsonl ../output/elms_tif_detail_requests.csv \
	../output/elms_tif_pdf_manifest.csv ../output/elms_rda_exhibit_manifest.csv
include ../../shared/code/generic.make

../%/elms_matter_index.jsonl ../%/elms_matter_index_requests.csv: download_elms_matter_index.R \
	| ../output ../report ../temp
	$(R) $<

../%/elms_tif_details.jsonl ../%/elms_tif_detail_requests.csv: download_elms_tif_details.R \
	../output/elms_matter_index.jsonl | ../output ../report ../temp
	$(R) $<

../output/elms_tif_pdf_manifest.csv: download_elms_tif_pdfs.R \
	../output/elms_tif_details.jsonl | ../output ../report ../temp
	$(R) $<

../output/elms_rda_exhibit_manifest.csv: download_elms_rda_exhibits.R \
	../output/elms_tif_details.jsonl ../output/elms_tif_pdf_manifest.csv | ../output ../report ../temp
	$(R) $<
