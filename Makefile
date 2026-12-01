PYTHON ?= python3

.PHONY: observe-up observe-down observe-smoke
observe-up observe-down observe-smoke:
	$(PYTHON) scripts/dev.py $@

.PHONY: setup up down logs lint format test test-p2 test-p3 hash-study crawl-p3 truth smoke crawl reconcile bench-parser
setup up down logs lint format test test-p2 test-p3 hash-study crawl-p3 truth smoke crawl reconcile bench-parser:
	$(PYTHON) scripts/dev.py $@
