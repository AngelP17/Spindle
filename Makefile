PYTHON ?= .venv/bin/python
QUARTER ?= 2026Q1
FROM ?= 2026-01-01
TO ?= 2026-01-31
LANDING ?= data/landing
LAKE ?= data/lake
.PHONY: setup lint test fetch run demo clean-tmp
setup:
	python3 -m venv .venv
	$(PYTHON) -m pip install -e '.[dev]'
lint:
	$(PYTHON) -m ruff check src tests
test:
	mkdir -p tmp
	$(PYTHON) -m pytest -q tests -p no:cacheprovider --basetemp=tmp/pytest
fetch:
	$(PYTHON) -m spindle.fetch $(QUARTER) --from $(FROM) --to $(TO)
run:
	$(PYTHON) -m spindle.cli --landing $(LANDING) --lake $(LAKE) --from $(FROM) --to $(TO)
demo:
	$(PYTHON) -m spindle.cli --demo
clean-tmp:
	rm -rf -- tmp
.PHONY: quarter-audit quarter
quarter-audit:
	$(PYTHON) scripts/audit_q1.py data/archives/2026Q1.zip
quarter:
	$(PYTHON) -m spindle.quarter --archive data/archives/2026Q1.zip
.PHONY: verify-quarter
verify-quarter:
	$(PYTHON) -m spindle.fetch 2026Q1 --archive-only --sha256 cad66574292b89bae8ec8370dbb5e90d2e0b45d61341502708df328fdb15ed5c
	$(PYTHON) -m spindle.quarter --archive data/archives/2026Q1.zip --enforce
