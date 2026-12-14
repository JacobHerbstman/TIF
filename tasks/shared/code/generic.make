SHELL := bash
SHARED_CODE := $(patsubst %/,%,$(dir $(lastword $(MAKEFILE_LIST))))
OOPR = ../output ../temp ../report ../input

.NOTPARALLEL:

../input ../output ../report ../temp slurmlogs:
	mkdir -p $@

run.sbatch: $(SHARED_CODE)/../../setup_environment/code/run.sbatch | slurmlogs
	ln -sf $< $@

.PHONY: FORCE_UPSTREAM
FORCE_UPSTREAM:

# Upstream outputs built through the rule below are not intermediate files to delete.
.PRECIOUS: ../tasks/% ../../% ../../../% ../../../../%

# Each upstream output is checked once per build: the top-level make creates a scratch folder that every sub-make
# shares, and an output already checked in the same build is not walked again.
ifndef UPSTREAM_CHECKED
export UPSTREAM_CHECKED := $(shell mktemp -d)
endif

.SECONDEXPANSION:
../tasks/% ../../% ../../../% ../../../../%: $$(if $$(findstring /output/,$$@),FORCE_UPSTREAM)
	@case "$@" in \
		*/output/*) target="$@"; task="$${target%/output/*}"; output="../output/$${target##*/output/}" ;; \
		*) echo "Missing prerequisite: $@" >&2; exit 1 ;; \
	esac; \
	checked="$(UPSTREAM_CHECKED)/$$(cd "$$task" && pwd -P | tr / _)__$$(echo "$${output#../output/}" | tr / _)"; \
	if [ ! -e "$$checked" ]; then $(MAKE) -C "$$task/code" "$$output" && touch "$$checked"; fi
