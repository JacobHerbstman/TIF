SHELL = bash
include ../../shared/code/shell_functions.make

ISBE_FILES = \
	isbe_data_dictionary.txt \
	isbe_committees.parquet \
	isbe_candidates.parquet \
	isbe_candidate_elections.parquet \
	isbe_cmte_candidate_links.parquet \
	isbe_officers.parquet \
	isbe_cmte_officer_links.parquet \
	isbe_filed_docs.parquet \
	isbe_receipts.parquet \
	isbe_download_manifest.csv

CROSSWALK_FILES = \
	isbe_chicago_official_committees.parquet \
	chicago_leadership_terms.csv

all: $(addprefix ../output/,$(ISBE_FILES)) $(addprefix ../output/,$(CROSSWALK_FILES))
include ../../shared/code/generic.make

$(addprefix ../%/,$(ISBE_FILES)): download_isbe_contributions.R | $(OOPR)
	$(R) $<

$(addprefix ../%/,$(CROSSWALK_FILES)): build_chicago_official_committees.R \
	chicago_leadership_terms.csv \
	../output/isbe_committees.parquet \
	../output/isbe_candidates.parquet \
	../output/isbe_cmte_candidate_links.parquet \
	../output/isbe_officers.parquet \
	../output/isbe_cmte_officer_links.parquet \
	../input/chicago_alderman_terms.csv | $(OOPR)
	$(R) $<

../input/chicago_alderman_terms.csv: ../../create_alderman_data/output/chicago_alderman_terms.csv | ../input
	ln -sf $< $@
