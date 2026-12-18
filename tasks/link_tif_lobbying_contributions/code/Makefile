SHELL = bash
include ../../shared/code/shell_functions.make

LOBBY_INPUTS = \
	lobbyists.csv \
	lobbyist_employer_client_combo.csv \
	lobbying_activity.csv \
	lobbyist_compensation.csv \
	lobbyist_contributions.csv \
	lobbyist_registry_2010_hist.csv \
	lobbyist_registry_2011_hist.csv \
	lobbyist_registry_2012_hist.csv \
	lobbyist_registry_2013_hist.csv

ISBE_INPUTS = \
	isbe_receipts.parquet \
	isbe_chicago_official_committees.parquet \
	chicago_leadership_terms.csv

EDS_INPUTS = \
	rda_eds_deal_network.parquet \
	rda_eds_entities_standardized.parquet \
	rda_eds_filings.parquet

LOBBY_LINK_OUTPUTS = \
	tif_lobbyist_client_links.parquet \
	tif_lobbying_activity_links.parquet \
	tif_lobbyist_compensation_links.parquet \
	tif_lobbyist_contribution_links.parquet \
	chicago_lobbyist_contributions_clean.parquet

ISBE_LINK_OUTPUTS = \
	tif_isbe_contribution_links.parquet \
	isbe_chicago_receipts_clean.parquet

SUMMARY_OUTPUTS = \
	tif_deal_political_connections.parquet \
	desc_tif_lobbying_by_alderman.csv \
	desc_tif_donations_summary.csv

all: $(addprefix ../output/,$(LOBBY_LINK_OUTPUTS)) $(addprefix ../output/,$(ISBE_LINK_OUTPUTS)) $(addprefix ../output/,$(SUMMARY_OUTPUTS))
include ../../shared/code/generic.make

$(addprefix ../%/,$(LOBBY_LINK_OUTPUTS)): link_tif_lobbying.R \
	$(addprefix ../input/,$(LOBBY_INPUTS)) \
	$(addprefix ../input/,$(EDS_INPUTS)) \
	../input/elms_tif_matters.parquet \
	../input/chicago_alderman_terms.csv \
	../input/chicago_leadership_terms.csv | $(OOPR)
	$(R) $<

$(addprefix ../%/,$(ISBE_LINK_OUTPUTS)): link_tif_isbe_contributions.R \
	../output/tif_lobbyist_client_links.parquet \
	$(addprefix ../input/,$(ISBE_INPUTS)) \
	$(addprefix ../input/,$(EDS_INPUTS)) \
	../input/chicago_alderman_terms.csv | $(OOPR)
	$(R) $<

$(addprefix ../%/,$(SUMMARY_OUTPUTS)): build_tif_political_summary.R \
	../output/tif_lobbyist_client_links.parquet \
	../output/tif_lobbying_activity_links.parquet \
	../output/tif_lobbyist_compensation_links.parquet \
	../output/tif_lobbyist_contribution_links.parquet \
	../output/tif_isbe_contribution_links.parquet \
	../input/rda_eds_deal_network.parquet | $(OOPR)
	$(R) $<

$(addprefix ../input/,$(LOBBY_INPUTS)): ../input/%: ../../download_chicago_lobbyists/output/% | ../input
	ln -sf $< $@

$(addprefix ../input/,$(ISBE_INPUTS)): ../input/%: ../../download_isbe_contributions/output/% | ../input
	ln -sf $< $@

$(addprefix ../input/,$(EDS_INPUTS)): ../input/%: ../../parse_rda_eds/output/% | ../input
	ln -sf $< $@

../input/elms_tif_matters.parquet: ../../build_elms_tif_tables/output/elms_tif_matters.parquet | ../input
	ln -sf $< $@

../input/chicago_alderman_terms.csv: ../../create_alderman_data/output/chicago_alderman_terms.csv | ../input
	ln -sf $< $@
