SHELL = bash
include ../../shared/code/shell_functions.make

all: ../output/R_packages.txt ../output/Python_report_packages.txt
include ../../shared/code/generic.make

../output/R_packages.txt: packages.R | ../output ../report
	$(R) $<

../output/Python_report_packages.txt: setup_python_env.sh report_requirements.txt | ../output ../report
	bash $<
