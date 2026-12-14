SHELL = bash
include ../../shared/code/shell_functions.make

all: ../output/elms_rda_pdf_text.parquet ../output/elms_tif_amendment_parsed.parquet
include ../../shared/code/generic.make

../output/elms_rda_pdf_text.parquet: extract_rda_pdf_text.R \
	../input/elms_tif_matters.parquet \
	../input/elms_tif_pdf_manifest.csv \
	../input/elms_tif_pdfs \
	../input/elms_rda_exhibit_manifest.csv \
	../input/elms_rda_exhibits | $(OOPR)
	$(R) $<

../output/elms_tif_amendment_parsed.parquet: parse_rda_amendments.R \
	../../shared/code/extract_rda_timelines.R \
	../../shared/code/address_segments.R \
	../output/elms_rda_pdf_text.parquet \
	../input/elms_tif_matters.parquet | $(OOPR)
	$(R) $<

../input/elms_tif_matters.parquet: ../../build_elms_tif_tables/output/elms_tif_matters.parquet | ../input
	ln -sf $< $@

../input/elms_tif_pdf_manifest.csv: ../../download_elms_tif/output/elms_tif_pdf_manifest.csv | ../input
	ln -sf $< $@

../input/elms_tif_pdfs: ../../download_elms_tif/output/elms_tif_pdfs | ../input
	ln -sfn $< $@

../input/elms_rda_exhibit_manifest.csv: ../../download_elms_tif/output/elms_rda_exhibit_manifest.csv | ../input
	ln -sf $< $@

../input/elms_rda_exhibits: ../../download_elms_tif/output/elms_rda_exhibits | ../input
	ln -sfn $< $@
