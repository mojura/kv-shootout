# Durability Parity Notes

When comparing embedded key-value stores on write-heavy workloads, the underlying OS durability barrier issued on commit dominates latency. A fair comparison requires distinguishing between **full power-loss durability** (flushing volatile drive caches) and **OS-crash-safe durability** (flushing kernel page caches without a drive-cache barrier).

## Commit Barriers by Engine (macOS vs. Linux)

| Engine / Mode | Configuration | macOS (`darwin`) Commit Barrier | Linux Commit Barrier | Durability Class |
| :--- | :--- | :--- | :--- | :--- |
| **Kura (`SyncFull`)** | Default (`Options{SyncMode: kura.SyncFull}`) | 2× `F_FULLFSYNC` (value log / index pages, then superblock) via `os.File.Sync` | `fdatasync` barriers in strict write order | Power-loss safe |
| **Kura (`SyncNormal`)** | `Options{SyncMode: kura.SyncNormal}` | `syscall.Fsync` (omits `F_FULLFSYNC` drive-cache flush) | `fdatasync` barriers in strict write order | OS-crash safe (matches SQLite `PRAGMA synchronous = NORMAL`) |
| **bbolt** | Default (`NoSync: false`) | 2× `F_FULLFSYNC` (data pages, then metapage) | `fdatasync` barriers | Power-loss safe |
| **LMDB** | Default (`env.Open(dir, 0, 0o600)`) | 1× `F_FULLFSYNC` (data) + `O_DSYNC` metapage write | `fdatasync` + `O_DSYNC` metapage | Power-loss safe |
| **BadgerDB** | `WithSyncWrites(true)` | `msync(MS_SYNC)` on value log / WAL (omits `F_FULLFSYNC` drive-cache flush) | `msync(MS_SYNC)` / `fdatasync` | OS-crash safe on macOS |

## Practical Impact on macOS (Apple Silicon / APFS)

On macOS with APFS, `fcntl(fd, F_FULLFSYNC)` forces a full storage-controller cache flush and typically costs several milliseconds per barrier (~4–8 ms on Apple M-series SSDs), whereas `fsync(2)` and `msync(MS_SYNC)` flush dirty pages out of the kernel buffer cache in tens of microseconds without issuing `F_FULLFSYNC`.

Consequently, on macOS:

- **Compare power-loss-safe modes together:** Kura `SyncFull`, bbolt (`NoSync: false`), and LMDB (default).
- **Compare OS-crash-safe modes together:** Kura `SyncNormal` and BadgerDB (`WithSyncWrites(true)`).

On Linux, `fdatasync` / `fsync` is the standard durability barrier across engines, so Kura `SyncFull` and `SyncNormal` converge in commit barrier behavior.

## Read Path Parity

Read paths are unaffected by `SyncMode`. By default, all cross-engine read benchmarks (`ReadPaths`, `ConcurrentPointRead`, `Million/Read`) verify caller-owned copies (`Store.Get`, `bytes.Clone`, `Item.ValueCopy`, copied LMDB `View`). Zero-copy scoped read benchmarks (`BenchmarkKuraViewReadPaths` via `kura.Cursor` `KeyView`/`ValueView`, and `BenchmarkLMDBRawReadPaths` / `BenchmarkLMDBRawPoint` / `BenchmarkLMDBConcurrentPointRead/RawRead` via LMDB `RawRead`) are separated into their own suites.
