all:
	$(MAKE) -C tasks/setup_environment/code
	$(MAKE) -C tasks/build_tif_sweeps/code
	$(MAKE) -C tasks/describe_tif_phase1/code
