SHELL = bash
include ../../shared/code/shell_functions.make

LOBBYIST_FILES = \
	lobbyists.csv \
	lobbyist_employers.csv \
	lobbyist_clients.csv \
	lobbyist_employer_client_combo.csv \
	lobbying_activity.csv \
	lobbyist_compensation.csv \
	lobbyist_contributions.csv \
	lobbyist_gifts.csv \
	lobbyist_registry_2010_hist.csv \
	lobbyist_registry_2011_hist.csv \
	lobbyist_registry_2012_hist.csv \
	lobbyist_registry_2013_hist.csv \
	chicago_lobbyist_downloads.csv

all: $(addprefix ../output/,$(LOBBYIST_FILES))
include ../../shared/code/generic.make

$(addprefix ../%/,$(LOBBYIST_FILES)): download_chicago_lobbyists.R | $(OOPR)
	$(R) $<
