SHELL_FUNCTIONS_MAKE := $(lastword $(MAKEFILE_LIST))
SHARED_CODE := $(patsubst %/,%,$(dir $(SHELL_FUNCTIONS_MAKE)))

FUNCTIONS = $(shell cat $(SHARED_CODE)/shell_functions.sh)
R = @$(FUNCTIONS); R_pc_and_slurm
PYTHON_ENV = $(SHARED_CODE)/../../setup_environment/output/python-env/bin/python
PYTHON = @$(FUNCTIONS); python_env=$(PYTHON_ENV) python_pc_and_slurm

ifneq (,$(findstring n,$(MAKEFLAGS)))
R := R
PYTHON := PYTHON
endif
