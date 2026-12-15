SHELL = bash
include ../../shared/code/shell_functions.make

OUTPUTS = \
	chicago_building_permits.parquet \
	building_permits_download_manifest.csv

all: $(addprefix ../output/,$(OUTPUTS))
include ../../shared/code/generic.make

$(addprefix ../%/,$(OUTPUTS)): download_building_permits.R | $(OOPR)
	$(R) $<
