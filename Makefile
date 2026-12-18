all:
	$(MAKE) -C tasks/setup_environment/code
	$(MAKE) -C tasks/build_tif_sweeps/code
	$(MAKE) -C tasks/describe_tif_phase1/code
	$(MAKE) -C tasks/link_tif_building_permits/code
	$(MAKE) -C tasks/parse_rda_eds/code
	$(MAKE) -C tasks/link_tif_lobbying_contributions/code
