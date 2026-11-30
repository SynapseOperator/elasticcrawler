PYTHON ?= python3

.PHONY: setup up down logs lint format test truth smoke
setup up down logs lint format test truth smoke:
	$(PYTHON) scripts/dev.py $@
