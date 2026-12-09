# KV Shootout

Reproducible cross-engine benchmarks comparing [Kura](https://github.com/mojura/kura) against embedded Go key-value stores under identical datasets, verification checks, and explicit durability parity.

## Engines Tested

| Engine | Module | Notes |
| :--- | :--- | :--- |
| **Kura** | `github.com/mojura/kura` | Pure-Go CoW B+ tree + external value log (`SyncFull` default and `SyncNormal`) |
| **bbolt** | `go.etcd.io/bbolt` `v1.5.0` | Pure-Go CoW B+ tree (`NoSync: false`) |
| **LMDB** | `github.com/PowerDNS/lmdb-go` `v1.9.4` | Cgo-backed memory-mapped CoW B+ tree (copied `View` and zero-copy `RawRead`) |
| **BadgerDB** | `github.com/dgraph-io/badger/v4` `v4.9.6` | Pure-Go LSM tree + value log (`WithSyncWrites(true)`) |

## Workload Methodology

All engines share the same deterministic dataset generator (`seed = 1`) and verify every returned key and value:

- **Dataset (`Million` and `Small`):** 1,000,000 keys (or 4,096 keys for `Small`), 4-byte big-endian keys, alternating 32 B inline and 512 B external values (`Mixed`), plus all-32 B (`Inline`) and all-512 B (`External`) layouts.
- **Point reads (`ReadPaths` / `Million/Read/Point`):** Caller-owned copies (`Get` / `bytes.Clone` / `ValueCopy`) measuring `GetInline`, `GetExternal`, `GetMiss`, and 65,536-lookup `p50`/`p99` latencies.
- **Range scans (`Scan100` / `Scan1000`):** Verified ordered range scans reporting `keys/s` (and `scans/s` in `Million`), plus zero-copy `Cursor.KeyView`/`ValueView` (Kura) and `RawRead` (LMDB) suites.
- **Concurrent point reads (`ConcurrentPointRead`):** 1, 4, and 8 reader goroutines against a warm 1,000,000-key `Mixed` dataset, reporting aggregate `reads/s`.
- **Durable writes (`DurableWrites`):** Durable single-key commits (`SinglePut`, `ops/s`) and 1,000-key atomic batch commits (`Batch1000`, `keys/s`).

## Durability Parity

Write latency on macOS depends heavily on whether an engine issues `F_FULLFSYNC` (full power-loss durability) or `fsync`/`msync(MS_SYNC)` (OS-crash-safe durability).

- **Power-loss safe (macOS):** Kura `SyncFull`, bbolt (`NoSync: false`), and LMDB (default).
- **OS-crash safe (macOS):** Kura `SyncNormal` and BadgerDB (`WithSyncWrites(true)`).

See [durability-parity.md](durability-parity.md) for full barrier-by-barrier details across macOS and Linux.

## Reproducing Benchmarks

All four engines live in a single `go.mod` with no build tags or `-modfile` flags required. Note that LMDB requires Cgo (`CGO_ENABLED=1` and a C compiler).

### Verify all engine adapters

```sh
go test -count=1 ./...
```

### Run cross-engine comparisons

```sh
# Durable single-key and 1,000-key batch writes across all 4 engines:
go test -run '^$' -bench 'DurableWrites$' -benchmem -count=3 .

# Warm 1M-key mixed point reads (32 B / 512 B) and 1,000-key range scans:
go test -run '^$' -bench 'ReadPaths$/^Million$/^Mixed$/^(GetInline|GetExternal|Scan1000)$' -benchmem -count=3 .

# Concurrent point reads at 8 goroutines (1M mixed keys):
go test -run '^$' -bench 'ConcurrentPointRead$/^(8|Copied/8)$' -benchmem -count=3 .

# Full 1M-key sequential/random write + read suites:
go test -run '^$' -bench 'Million$' -benchmem -count=1 .
```

### Run per-engine targets via `make`

```sh
make test
make bench-kura   COUNT=3 BENCH='^BenchmarkKuraDurableWrites$'
make bench-bbolt  COUNT=3 BENCH='^BenchmarkBoltDurableWrites$'
make bench-lmdb   COUNT=3 BENCH='^BenchmarkLMDBDurableWrites$'
make bench-badger COUNT=3 BENCH='^BenchmarkBadgerDurableWrites$'
```
