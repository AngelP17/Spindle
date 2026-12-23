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
.PHONY: bench bench-report
BENCH_SIZES ?= 1,7,31,90
BENCH_REPEATS ?= 3
BENCH_OUT ?= benchmarks/results/q1_2026_g14.csv
BENCH_HOST ?= g14
BENCH_POWER ?=
bench:
	$(PYTHON) -m spindle.bench --archive data/archives/2026Q1.zip --sizes $(BENCH_SIZES) \
	  --repeats $(BENCH_REPEATS) --out $(BENCH_OUT) --host-label $(BENCH_HOST) --power-mode '$(BENCH_POWER)' \
	  --reference src/spindle/reference/backblaze_2026q1.csv
bench-report:
	$(PYTHON) scripts/plot_benchmarks.py $(BENCH_OUT) --markdown benchmarks/results/summary.md \
	  --png benchmarks/results/scaling.png --svg benchmarks/results/scaling.svg
.PHONY: drift-check
DRIFT_OLD ?= data/landing/2016Q1
DRIFT_NEW ?= data/landing/2026Q1
drift-check:
	rm -rf -- tmp/drift
	$(PYTHON) scripts/drift_check.py --old $(DRIFT_OLD) --new $(DRIFT_NEW) \
	  --work tmp/drift --out tmp/drift/result.json --isolation
