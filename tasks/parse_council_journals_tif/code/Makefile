SHELL = bash
include ../../shared/code/shell_functions.make

all: ../output/journal_tif_pages.parquet ../output/council_journal_scan_summary.csv \
	../output/journal_tif_ordinances.parquet
include ../../shared/code/generic.make

../%/journal_tif_pages.parquet ../%/council_journal_scan_summary.csv: index_journal_tif_pages.R \
	../input/council_journal_pdf_manifest.csv \
	../input/journal_pdfs | $(OOPR)
	$(R) $<

../output/journal_tif_ordinances.parquet: parse_journal_tif_ordinances.R \
	../output/journal_tif_pages.parquet \
	../input/journal_pdfs | $(OOPR)
	$(R) $<

../input/council_journal_pdf_manifest.csv: ../../download_council_journals/output/council_journal_pdf_manifest.csv | ../input
	ln -sf $< $@

../input/journal_pdfs: ../../download_council_journals/output/journal_pdfs | ../input
	ln -sfn $< $@
