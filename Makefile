# Test runners. Needs the dev extras (pip install -e '.[dev]') and a built extension (maturin develop --release).
PY ?= python
SEEDS ?= 150

.PHONY: test fast sim soak bench bench-quick bench-micro

test:        ## everything except the 1M-message soak, in parallel
	$(PY) -m pytest -n auto -m "not slow" --sim-seeds $(SEEDS)

fast:        ## smoke: fewer seeds / hypothesis examples
	$(PY) -m pytest -n auto -m "not slow" --sim-seeds 25 --hypothesis-examples 40

sim:         ## DST only, lots of seeds:  make sim SEEDS=5000
	$(PY) -m pytest -n auto tests/test_sim.py --sim-seeds $(SEEDS) --hypothesis-examples 1000

soak:
	$(PY) -m pytest -m slow

bench:       ## full latency/throughput run -> bench/report.html (+ bench/results/latest.json)
	$(PY) -m bench.run

bench-quick:
	$(PY) -m bench.run --quick

bench-micro: ## pytest-benchmark micro suite with SVG histograms
	$(PY) -m pytest bench/test_micro.py --benchmark-histogram=bench/results/hist --benchmark-autosave
