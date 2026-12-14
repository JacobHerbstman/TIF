SHELL = bash
include ../../shared/code/shell_functions.make

WARD_FILES = \
	wards_1981_1986.geojson \
	wards_1986_1992.geojson \
	wards_1992_1998.geojson \
	wards_1998_2003.geojson \
	historical_ward_downloads.csv

all: $(addprefix ../output/,$(WARD_FILES))
include ../../shared/code/generic.make

$(addprefix ../%/,$(WARD_FILES)): download_historical_wards.R | ../output ../report ../temp
	$(R) $<
