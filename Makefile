PYTHON ?= poetry run python -B
INPUTS ?= config/inputs.toml
CONFIG ?= config/full.toml
RUN_OUTPUT ?= output/reproduction

.PHONY: check verify-inputs full

check:
	$(PYTHON) -m unittest discover -s tests -v

verify-inputs:
	$(PYTHON) -m diversity_research.workflow verify-inputs --inputs "$(INPUTS)"

full:
	$(PYTHON) -m diversity_research.workflow run --inputs "$(INPUTS)" --config "$(CONFIG)" --output "$(RUN_OUTPUT)"
