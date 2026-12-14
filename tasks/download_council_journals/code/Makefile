SHELL = bash
include ../../shared/code/shell_functions.make

all: ../output/council_journal_manifest.csv ../output/council_journal_index_requests.csv \
	../output/council_journal_pdf_manifest.csv ../output/journal_pdfs
include ../../shared/code/generic.make

../%/council_journal_manifest.csv ../%/council_journal_index_requests.csv: download_journal_manifest.R | $(OOPR)
	$(R) $<

../output/council_journal_pdf_manifest.csv: download_journal_pdfs.R \
	../output/council_journal_manifest.csv | $(OOPR)
	$(R) $<

../output/journal_pdfs: ../output/council_journal_pdf_manifest.csv
	touch $@
