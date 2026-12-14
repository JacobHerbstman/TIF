SHELL = bash
include ../../shared/code/shell_functions.make

all: ../output/chicago_alderman_terms.csv ../output/chicago_alderman_panel.csv
include ../../shared/code/generic.make

../%/chicago_alderman_panel.csv ../%/chicago_alderman_terms.csv: create_alderman_panel.R \
	../adjudication/alderman_terms.csv | ../output ../report
	$(R) $<
