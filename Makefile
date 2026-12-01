PYTHON ?= python3

.PHONY: setup up down logs lint format test truth smoke crawl reconcile bench-parser
setup up down logs lint format test truth smoke crawl reconcile bench-parser:
	$(PYTHON) scripts/dev.py $@
