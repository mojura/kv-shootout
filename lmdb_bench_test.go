package shootout

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/PowerDNS/lmdb-go/lmdb"
)

const (
	lmdbBenchmarkDB = "keys"
	lmdbMapSize     = 4 << 30
	lmdbMaxReaders  = 256
)

// BenchmarkLMDBMillion runs the million-key workload against LMDB.
func BenchmarkLMDBMillion(b *testing.B) {
	benchmarkMillion(b, openLMDBBenchmark)
}

// BenchmarkLMDBReadPaths gives the verified read workloads a copied LMDB reference.
func BenchmarkLMDBReadPaths(b *testing.B) {
	benchmarkReadPaths(b, openLMDBBenchmark)
}

// BenchmarkLMDBDurableWrites measures durable single-key and 1,000-key commits on LMDB.
func BenchmarkLMDBDurableWrites(b *testing.B) {
	benchmarkDurableWrites(b, openLMDBBenchmark)
}

// BenchmarkLMDBRawReadPaths measures zero-copy, zero-alloc scoped LMDB reads via RawRead.
func BenchmarkLMDBRawReadPaths(b *testing.B) {
	for _, size := range []struct {
		name string
		keys int
	}{{"Small", benchmarkBatchSize}, {"Million", benchmarkKeyCount}} {
		b.Run(size.name, func(b *testing.B) {
			for _, layout := range []string{"Mixed", "Inline", "External"} {
				b.Run(layout, func(b *testing.B) {
					var (
						d = makeReadBenchmarkDataset(size.keys, layout)
						s = populateReadBenchmark(b, d, openLMDBBenchmark).(*lmdbBenchmarkStore)
					)

					if layout == "Mixed" {
						b.Run("GetInline", func(b *testing.B) { benchmarkLMDBRawGet(b, d, s, benchmarkGetInline) })
						b.Run("GetExternal", func(b *testing.B) { benchmarkLMDBRawGet(b, d, s, benchmarkGetExternal) })
						b.Run("GetMiss", func(b *testing.B) { benchmarkLMDBRawGet(b, d, s, benchmarkGetMiss) })
					}

					b.Run("Scan100", func(b *testing.B) { benchmarkLMDBRawScan(b, d, s, 100) })
					b.Run("Scan1000", func(b *testing.B) { benchmarkLMDBRawScan(b, d, s, 1_000) })
				})
			}
		})
	}
}

// BenchmarkLMDBRawPoint measures 65,536 zero-copy LMDB point reads on 1M keys.
func BenchmarkLMDBRawPoint(b *testing.B) {
	b.StopTimer()
	var (
		d = makeBenchmarkDataset(false)
		s = populateReadBenchmark(b, d, openLMDBBenchmark).(*lmdbBenchmarkStore)
	)

	rng := rand.New(rand.NewSource(benchmarkSeed))
	var points = make([]int, benchmarkPointCount)
	for i := range points {
		points[i] = rng.Intn(benchmarkKeyCount)
	}

	txn, err := s.openRawReadTxn()
	if err != nil {
		b.Fatal(err)
	}
	defer txn.Abort()

	var latencies = make([]time.Duration, len(points))
	b.ResetTimer()
	b.StartTimer()
	for range b.N {
		for i, key := range points {
			var query = d.mutations[key].Key
			start := time.Now()
			if err = txn.Renew(); err != nil {
				b.Fatal(err)
			}

			value, getErr := txn.Get(s.dbi, query)
			if getErr != nil || !bytes.Equal(value, d.value(key)) {
				txn.Reset()
				b.Fatalf("raw get key %d: length %d, error %v", key, len(value), getErr)
			}

			txn.Reset()
			latencies[i] = time.Since(start)
		}
	}

	b.StopTimer()
	slices.Sort(latencies)
	b.ReportMetric(float64(latencies[(len(latencies)*50+99)/100-1].Nanoseconds()), "p50-ns")
	b.ReportMetric(float64(latencies[(len(latencies)*99+99)/100-1].Nanoseconds()), "p99-ns")
}

// BenchmarkLMDBConcurrentPointRead measures copied and RawRead LMDB point lookups at 1, 4, and 8 readers.
func BenchmarkLMDBConcurrentPointRead(b *testing.B) {
	var (
		d = makeReadBenchmarkDataset(benchmarkKeyCount, "Mixed")
		s = populateReadBenchmark(b, d, openLMDBBenchmark).(*lmdbBenchmarkStore)
	)

	b.Run("Copied", func(b *testing.B) {
		for _, goroutines := range []int{1, 4, 8} {
			b.Run(fmt.Sprintf("%d", goroutines), func(b *testing.B) {
				benchmarkConcurrentPointRead(b, d, goroutines, func(workerID int) (func(ops int, trace []int) error, func(), error) {
					var offset = workerID * (benchmarkPointCount / goroutines)
					return func(ops int, trace []int) error {
						for i := range ops {
							var mut = d.mutations[trace[(offset+i)%len(trace)]]
							value, err := s.Get(mut.Key)
							if err != nil || !bytes.Equal(value, mut.Value) {
								return fmt.Errorf("copied get key %x: length %d, error %v", mut.Key, len(value), err)
							}
						}

						return nil
					}, nil, nil
				})
			})
		}
	})

	b.Run("RawRead", func(b *testing.B) {
		for _, goroutines := range []int{1, 4, 8} {
			b.Run(fmt.Sprintf("%d", goroutines), func(b *testing.B) {
				benchmarkConcurrentPointRead(b, d, goroutines, func(workerID int) (func(ops int, trace []int) error, func(), error) {
					runtime.LockOSThread()
					txn, err := s.openRawReadTxn()
					if err != nil {
						runtime.UnlockOSThread()
						return nil, nil, err
					}

					var offset = workerID * (benchmarkPointCount / goroutines)
					var run = func(ops int, trace []int) error {
						for i := range ops {
							var mut = d.mutations[trace[(offset+i)%len(trace)]]
							if renewErr := txn.Renew(); renewErr != nil {
								return renewErr
							}

							value, getErr := txn.Get(s.dbi, mut.Key)
							if getErr != nil || !bytes.Equal(value, mut.Value) {
								txn.Reset()
								return fmt.Errorf("raw get key %x: length %d, error %v", mut.Key, len(value), getErr)
							}

							txn.Reset()
						}

						return nil
					}
					var cleanup = func() {
						txn.Abort()
						runtime.UnlockOSThread()
					}

					return run, cleanup, nil
				})
			})
		}
	})
}

// TestLMDBBenchmarkStore verifies durable writes and both copied and raw LMDB read paths.
func TestLMDBBenchmarkStore(t *testing.T) {
	var (
		s   *lmdbBenchmarkStore
		err error
	)

	if s, err = newLMDBBenchmarkStore(t.TempDir()); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if closeErr := s.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})

	var mutations = []mutation{
		{Key: []byte("k1"), Value: []byte("v1")},
		{Key: []byte("k2"), Value: []byte("v2")},
		{Key: []byte("k3"), Value: []byte("v3")},
	}

	if err = s.write(mutations); err != nil {
		t.Fatal(err)
	}

	got, err := s.Get([]byte("k2"))
	if err != nil || !bytes.Equal(got, []byte("v2")) {
		t.Fatalf("Get(k2) = %q, %v; want v2", got, err)
	}

	if _, err = s.Get([]byte("missing")); !errors.Is(err, errNotFound) {
		t.Fatalf("Get(missing) error = %v; want errNotFound", err)
	}

	txn, err := s.openRawReadTxn()
	if err != nil {
		t.Fatal(err)
	}
	defer txn.Abort()

	if err = txn.Renew(); err != nil {
		t.Fatal(err)
	}

	raw, err := txn.Get(s.dbi, []byte("k2"))
	if err != nil || !bytes.Equal(raw, []byte("v2")) {
		t.Fatalf("raw Get(k2) = %q, %v; want v2", raw, err)
	}

	cur, err := txn.OpenCursor(s.dbi)
	if err != nil {
		t.Fatal(err)
	}
	defer cur.Close()

	var seen int
	if err = scanLMDBRange(cur, []byte("k1"), []byte("k3"), func(key, value []byte) error {
		seen++
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if seen != 2 {
		t.Fatalf("raw scan saw %d entries, want 2", seen)
	}

	txn.Reset()

	var scanned []string
	if err = s.scan([]byte("k1"), []byte("k3"), func(key, value []byte) error {
		scanned = append(scanned, string(key)+"="+string(value))
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if len(scanned) != 2 || scanned[0] != "k1=v1" || scanned[1] != "k2=v2" {
		t.Fatalf("copied scan = %v; want [k1=v1 k2=v2]", scanned)
	}

	indexBytes, logBytes, err := s.sizes()
	if err != nil || indexBytes <= 0 || logBytes != 0 {
		t.Fatalf("sizes() = (%d, %d, %v); want (>0, 0, nil)", indexBytes, logBytes, err)
	}
}

func newLMDBBenchmarkStore(dir string) (s *lmdbBenchmarkStore, err error) {
	if dir, err = prepareStoreDirectory(dir); err != nil {
		return nil, err
	}

	var out lmdbBenchmarkStore
	out.dir = dir
	if out.env, err = lmdb.NewEnv(); err != nil {
		return nil, fmt.Errorf("create lmdb environment: %w", err)
	}

	if err = out.configure(); err != nil {
		return nil, errors.Join(err, out.Close())
	}

	if err = out.env.Open(dir, 0, 0o600); err != nil {
		return nil, errors.Join(fmt.Errorf("open lmdb environment %q: %w", dir, err), out.Close())
	}

	if err = out.openDBI(); err != nil {
		return nil, errors.Join(err, out.Close())
	}

	return &out, nil
}

type lmdbBenchmarkStore struct {
	env *lmdb.Env
	dir string
	dbi lmdb.DBI
}

func (s *lmdbBenchmarkStore) configure() (err error) {
	if err = s.env.SetMapSize(lmdbMapSize); err != nil {
		return fmt.Errorf("set lmdb map size: %w", err)
	}

	if err = s.env.SetMaxReaders(lmdbMaxReaders); err != nil {
		return fmt.Errorf("set lmdb max readers: %w", err)
	}

	if err = s.env.SetMaxDBs(1); err != nil {
		return fmt.Errorf("set lmdb max dbs: %w", err)
	}

	return nil
}

func (s *lmdbBenchmarkStore) openDBI() (err error) {
	if err = s.env.Update(func(txn *lmdb.Txn) (openErr error) {
		s.dbi, openErr = txn.CreateDBI(lmdbBenchmarkDB)
		return openErr
	}); err != nil {
		return fmt.Errorf("create lmdb benchmark database: %w", err)
	}

	return nil
}

func (s *lmdbBenchmarkStore) write(mutations []mutation) (err error) {
	if err = s.env.Update(func(txn *lmdb.Txn) (putErr error) {
		for _, mut := range mutations {
			if putErr = txn.Put(s.dbi, mut.Key, mut.Value, 0); putErr != nil {
				return putErr
			}
		}

		return nil
	}); err != nil {
		return fmt.Errorf("commit lmdb benchmark batch: %w", err)
	}

	return nil
}

// Get returns a caller-owned copy after closing the read transaction.
func (s *lmdbBenchmarkStore) Get(key []byte) (value []byte, err error) {
	if err = s.env.View(func(txn *lmdb.Txn) (getErr error) {
		value, getErr = txn.Get(s.dbi, key)
		return getErr
	}); err != nil {
		if lmdb.IsNotFound(err) {
			return nil, errNotFound
		}

		return nil, fmt.Errorf("read lmdb benchmark key: %w", err)
	}

	return value, nil
}

func (s *lmdbBenchmarkStore) scan(start, end []byte, visit func(key, value []byte) error) (err error) {
	if err = s.env.View(func(txn *lmdb.Txn) (scanErr error) {
		var cur *lmdb.Cursor
		if cur, scanErr = txn.OpenCursor(s.dbi); scanErr != nil {
			return scanErr
		}
		defer cur.Close()

		return scanLMDBRange(cur, start, end, visit)
	}); err != nil {
		return fmt.Errorf("scan lmdb benchmark range: %w", err)
	}

	return nil
}

func (s *lmdbBenchmarkStore) openRawReadTxn() (txn *lmdb.Txn, err error) {
	if txn, err = s.env.BeginTxn(nil, lmdb.Readonly); err != nil {
		return nil, fmt.Errorf("begin lmdb raw read transaction: %w", err)
	}

	txn.RawRead = true
	txn.Reset()
	return txn, nil
}

func (s *lmdbBenchmarkStore) openRawReadCursor() (txn *lmdb.Txn, cur *lmdb.Cursor, err error) {
	if txn, err = s.env.BeginTxn(nil, lmdb.Readonly); err != nil {
		return nil, nil, fmt.Errorf("begin lmdb raw scan transaction: %w", err)
	}

	txn.RawRead = true
	if cur, err = txn.OpenCursor(s.dbi); err != nil {
		txn.Abort()
		return nil, nil, fmt.Errorf("open lmdb raw scan cursor: %w", err)
	}

	txn.Reset()
	return txn, cur, nil
}

func (s *lmdbBenchmarkStore) sizes() (indexBytes, logBytes int64, err error) {
	if indexBytes, err = benchmarkFileSize(filepath.Join(s.dir, "data.mdb")); err != nil {
		return 0, 0, err
	}

	return indexBytes, 0, nil
}

// Close releases the benchmark LMDB environment.
func (s *lmdbBenchmarkStore) Close() (err error) {
	if s.env == nil {
		return nil
	}

	if err = s.env.Close(); err != nil {
		return fmt.Errorf("close lmdb benchmark environment: %w", err)
	}

	s.env = nil
	return nil
}

func openLMDBBenchmark(dir string) (s benchmarkStore, err error) {
	var store *lmdbBenchmarkStore
	if store, err = newLMDBBenchmarkStore(dir); err != nil {
		return nil, err
	}

	return store, nil
}

func scanLMDBRange(cur *lmdb.Cursor, start, end []byte, visit func(key, value []byte) error) (err error) {
	var op uint = lmdb.SetRange
	if len(start) == 0 {
		op = lmdb.First
	}

	key, value, err := cur.Get(start, nil, op)
	for err == nil && (len(end) == 0 || bytes.Compare(key, end) < 0) {
		if err = visit(key, value); err != nil {
			return err
		}

		key, value, err = cur.Get(nil, nil, lmdb.Next)
	}

	if lmdb.IsNotFound(err) {
		return nil
	}

	return err
}

func benchmarkLMDBRawGet(b *testing.B, d benchmarkDataset, s *lmdbBenchmarkStore, kind int) {
	b.StopTimer()
	rng := rand.New(rand.NewSource(benchmarkSeed))
	var (
		queries [benchmarkScanCount][]byte
		values  [benchmarkScanCount][]byte
	)

	for i := range queries {
		var key = rng.Intn(len(d.mutations)/2) * 2
		if kind == benchmarkGetExternal {
			key++
		}

		queries[i] = d.mutations[key].Key
		if kind == benchmarkGetMiss {
			queries[i] = append(bytes.Clone(queries[i]), 0)
			continue
		}

		values[i] = d.value(key)
	}

	txn, err := s.openRawReadTxn()
	if err != nil {
		b.Fatal(err)
	}
	defer txn.Abort()

	b.StartTimer()
	for i := 0; i < b.N; i++ {
		var q = i % len(queries)
		if err = txn.Renew(); err != nil {
			b.Fatal(err)
		}

		value, getErr := txn.Get(s.dbi, queries[q])
		switch kind {
		case benchmarkGetMiss:
			if !lmdb.IsNotFound(getErr) || value != nil {
				txn.Reset()
				b.Fatalf("raw get missing key %x: %x, %v", queries[q], value, getErr)
			}
		default:
			if getErr != nil || !bytes.Equal(value, values[q]) {
				txn.Reset()
				b.Fatalf("raw get key %x: length %d, error %v", queries[q], len(value), getErr)
			}
		}

		txn.Reset()
	}
}

func benchmarkLMDBRawScan(b *testing.B, d benchmarkDataset, s *lmdbBenchmarkStore, width int) {
	b.StopTimer()
	var starts = benchmarkScanStarts(len(d.mutations), width)
	txn, cur, err := s.openRawReadCursor()
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		cur.Close()
		txn.Abort()
	}()

	b.StartTimer()
	for i := 0; i < b.N; i++ {
		var start = starts[i%len(starts)]
		if err = txn.Renew(); err != nil {
			b.Fatal(err)
		}

		if err = cur.Renew(txn); err != nil {
			txn.Reset()
			b.Fatal(err)
		}

		if err = verifyLMDBRawScan(cur, d, start, start+width); err != nil {
			txn.Reset()
			b.Fatal(err)
		}

		txn.Reset()
	}

	b.StopTimer()
	b.ReportMetric(float64(width)*float64(b.N)/b.Elapsed().Seconds(), "keys/s")
}

func verifyLMDBRawScan(cur *lmdb.Cursor, d benchmarkDataset, start, end int) (err error) {
	var upper [benchmarkKeySize]byte
	binary.BigEndian.PutUint32(upper[:], uint32(end))

	var index = start
	key, value, err := cur.Get(d.mutations[start].Key, nil, lmdb.SetRange)
	for err == nil && bytes.Compare(key, upper[:]) < 0 {
		if index >= end || !bytes.Equal(key, d.mutations[index].Key) || !bytes.Equal(value, d.value(index)) {
			return fmt.Errorf("unexpected entry at key %d", index)
		}

		index++
		key, value, err = cur.Get(nil, nil, lmdb.Next)
	}

	if err != nil && !lmdb.IsNotFound(err) {
		return err
	}

	if index != end {
		return fmt.Errorf("read %d entries, want %d", index-start, end-start)
	}

	return nil
}
