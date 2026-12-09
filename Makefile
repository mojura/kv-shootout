COUNT ?= 1
BENCH ?=
BENCHFLAGS ?=
BENCH_ARGS = -run='^$$' -benchmem -count=$(COUNT) $(BENCHFLAGS)

.PHONY: help test bench bench-kura bench-bbolt bench-lmdb bench-badger

help:
	@echo "Targets:"
	@echo "  test          Run adapter verification tests across all engines"
	@echo "  bench         Run benchmarks for Kura, bbolt, LMDB, and BadgerDB"
	@echo "  bench-kura    Run Kura benchmarks"
	@echo "  bench-bbolt   Run bbolt benchmarks"
	@echo "  bench-lmdb    Run LMDB benchmarks"
	@echo "  bench-badger  Run BadgerDB benchmarks"
	@echo ""
	@echo "Variables: BENCH=<regex> COUNT=$(COUNT) BENCHFLAGS=<flags>"

test:
	go test -count=1 ./...

bench: bench-kura bench-bbolt bench-lmdb bench-badger

bench-kura:
	go test $(BENCH_ARGS) -bench='$(or $(BENCH),^BenchmarkKura)' .

bench-bbolt:
	go test $(BENCH_ARGS) -bench='$(or $(BENCH),^BenchmarkBolt)' .

bench-lmdb:
	go test $(BENCH_ARGS) -bench='$(or $(BENCH),^BenchmarkLMDB)' .

bench-badger:
	go test $(BENCH_ARGS) -bench='$(or $(BENCH),^BenchmarkBadger)' .
