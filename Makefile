PYTHON ?= python3

.PHONY: setup up down logs lint format test test-p2 test-p3 hash-study crawl-p3 truth smoke crawl reconcile bench-parser
setup up down logs lint format test test-p2 test-p3 hash-study crawl-p3 truth smoke crawl reconcile bench-parser:
	$(PYTHON) scripts/dev.py $@
