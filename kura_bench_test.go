package shootout

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/mojura/kura"
)

// BenchmarkKuraMillion runs the million-key workload against Kura (SyncFull).
func BenchmarkKuraMillion(b *testing.B) {
	benchmarkMillion(b, openKuraBenchmark)
}

// BenchmarkKuraMillionSyncMode compares SyncFull, SyncNormal, and SyncNone on
// one million sequential and random writes.
func BenchmarkKuraMillionSyncMode(b *testing.B) {
	var modes = []struct {
		name string
		mode kura.SyncMode
	}{
		{name: "SyncFull", mode: kura.SyncFull},
		{name: "SyncNormal", mode: kura.SyncNormal},
		{name: "SyncNone", mode: kura.SyncNone},
	}

	for _, tc := range modes {
		b.Run(tc.name, func(sub *testing.B) {
			var open = openKuraBenchmarkWithOptions(kura.Options{SyncMode: tc.mode})
			sub.Run("SequentialWrite", func(ss *testing.B) {
				ss.StopTimer()
				var d = makeBenchmarkDataset(false)
				d.measureWrites(ss, open)
			})
			sub.Run("RandomWrite", func(ss *testing.B) {
				ss.StopTimer()
				var d = makeBenchmarkDataset(true)
				d.measureWrites(ss, open)
			})
		})
	}
}

// BenchmarkKuraReadPaths isolates verified point reads and scans by value layout.
func BenchmarkKuraReadPaths(b *testing.B) {
	benchmarkReadPaths(b, openKuraBenchmark)
}

// BenchmarkKuraViewReadPaths measures zero-copy Cursor KeyView/ValueView range scans.
func BenchmarkKuraViewReadPaths(b *testing.B) {
	for _, size := range []struct {
		name string
		keys int
	}{{"Small", benchmarkBatchSize}, {"Million", benchmarkKeyCount}} {
		b.Run(size.name, func(b *testing.B) {
			for _, layout := range []string{"Mixed", "Inline", "External"} {
				b.Run(layout, func(b *testing.B) {
					var (
						d = makeReadBenchmarkDataset(size.keys, layout)
						s = populateReadBenchmark(b, d, openKuraBenchmark).(*kuraBenchmarkStore)
					)

					b.Run("Scan100", func(b *testing.B) { benchmarkKuraViewScan(b, d, s.store, 100) })
					b.Run("Scan1000", func(b *testing.B) { benchmarkKuraViewScan(b, d, s.store, 1_000) })
				})
			}
		})
	}
}

// BenchmarkKuraConcurrentPointRead measures Kura Store.Get throughput at 1, 4, and 8 readers.
func BenchmarkKuraConcurrentPointRead(b *testing.B) {
	var (
		d = makeReadBenchmarkDataset(benchmarkKeyCount, "Mixed")
		s = populateReadBenchmark(b, d, openKuraBenchmark).(*kuraBenchmarkStore)
	)

	for _, goroutines := range []int{1, 4, 8} {
		b.Run(fmt.Sprintf("%d", goroutines), func(b *testing.B) {
			benchmarkConcurrentPointRead(b, d, goroutines, func(workerID int) (func(ops int, trace []int) error, func(), error) {
				var offset = workerID * (benchmarkPointCount / goroutines)
				return func(ops int, trace []int) error {
					for i := range ops {
						var mut = d.mutations[trace[(offset+i)%len(trace)]]
						value, err := s.Get(mut.Key)
						if err != nil || !bytes.Equal(value, mut.Value) {
							return fmt.Errorf("kura get key %x: length %d, error %v", mut.Key, len(value), err)
						}
					}

					return nil
				}, nil, nil
			})
		})
	}
}

// BenchmarkKuraDurableWrites measures durable single-key Put and 1,000-key
// Batch/Apply commits on Kura under SyncFull (default) and SyncNormal.
func BenchmarkKuraDurableWrites(b *testing.B) {
	var modes = []struct {
		name string
		mode kura.SyncMode
	}{
		{name: "SyncFull", mode: kura.SyncFull},
		{name: "SyncNormal", mode: kura.SyncNormal},
	}

	for _, tc := range modes {
		b.Run(tc.name, func(b *testing.B) {
			benchmarkKuraWrites(b, kura.Options{SyncMode: tc.mode})
		})
	}
}

// TestKuraBenchmarkStore verifies durable writes, reads, and Cursor scans on Kura.
func TestKuraBenchmarkStore(t *testing.T) {
	var (
		s   *kuraBenchmarkStore
		err error
	)

	if s, err = newKuraBenchmarkStore(t.TempDir(), kura.Options{}); err != nil {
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

	var scanned []string
	if err = s.scan([]byte("k1"), []byte("k3"), func(key, value []byte) error {
		scanned = append(scanned, string(key)+"="+string(value))
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if len(scanned) != 2 || scanned[0] != "k1=v1" || scanned[1] != "k2=v2" {
		t.Fatalf("scan = %v; want [k1=v1 k2=v2]", scanned)
	}

	indexBytes, logBytes, err := s.sizes()
	if err != nil || indexBytes <= 0 || logBytes < 0 {
		t.Fatalf("sizes() = (%d, %d, %v); want (>0, >=0, nil)", indexBytes, logBytes, err)
	}
}

func newKuraBenchmarkStore(dir string, options kura.Options) (s *kuraBenchmarkStore, err error) {
	var out kuraBenchmarkStore
	out.batch = kura.NewBatch()

	if out.store, err = kura.NewStoreWithOptions(dir, options); err != nil {
		return nil, fmt.Errorf("open kura store %q: %w", dir, err)
	}

	return &out, nil
}

type kuraBenchmarkStore struct {
	store *kura.Store
	batch *kura.Batch
}

func (s *kuraBenchmarkStore) write(mutations []mutation) (err error) {
	s.batch.Reset()
	for _, mut := range mutations {
		s.batch.Put(mut.Key, mut.Value)
	}

	if err = s.store.Apply(s.batch); err != nil {
		return fmt.Errorf("commit kura benchmark batch: %w", err)
	}

	return nil
}

func (s *kuraBenchmarkStore) Get(key []byte) (value []byte, err error) {
	if value, err = s.store.Get(key); err != nil {
		if errors.Is(err, kura.ErrNotFound) {
			return nil, errNotFound
		}

		return nil, fmt.Errorf("read kura benchmark key: %w", err)
	}

	return value, nil
}

func (s *kuraBenchmarkStore) scan(start, end []byte, visit func(key, value []byte) error) (err error) {
	var cur *kura.Cursor
	if cur, err = s.store.Scan(start, end); err != nil {
		return fmt.Errorf("open kura benchmark cursor: %w", err)
	}
	defer func() { err = errors.Join(err, cur.Close()) }()

	for cur.Next() {
		if err = visit(cur.Key(), cur.Value()); err != nil {
			return err
		}
	}

	if err = cur.Err(); err != nil {
		return fmt.Errorf("scan kura benchmark range: %w", err)
	}

	return nil
}

func (s *kuraBenchmarkStore) sizes() (indexBytes, logBytes int64, err error) {
	var stats = s.store.Stats()
	return stats.IndexBytes, stats.ValueLogBytes, nil
}

func (s *kuraBenchmarkStore) Close() (err error) {
	if s.store == nil {
		return nil
	}

	if err = s.store.Close(); err != nil {
		return fmt.Errorf("close kura benchmark store: %w", err)
	}

	s.store = nil
	return nil
}

func openKuraBenchmark(dir string) (s benchmarkStore, err error) {
	var store *kuraBenchmarkStore
	if store, err = newKuraBenchmarkStore(dir, kura.Options{}); err != nil {
		return nil, err
	}

	return store, nil
}

func openKuraBenchmarkWithOptions(options kura.Options) (open benchmarkOpener) {
	return func(dir string) (s benchmarkStore, err error) {
		var store *kuraBenchmarkStore
		if store, err = newKuraBenchmarkStore(dir, options); err != nil {
			return nil, err
		}

		return store, nil
	}
}

func benchmarkKuraWrites(b *testing.B, options kura.Options) {
	b.Run("SinglePut", func(b *testing.B) {
		var (
			s   *kura.Store
			err error
		)

		if s, err = kura.NewStoreWithOptions(b.TempDir(), options); err != nil {
			b.Fatal(err)
		}

		b.Cleanup(func() {
			if closeErr := s.Close(); closeErr != nil {
				b.Error(closeErr)
			}
		})

		var (
			val = bytes.Repeat([]byte{0x1f}, benchmarkInlineSize)
			key [benchmarkKeySize]byte
		)

		b.ResetTimer()
		for i := range b.N {
			binary.BigEndian.PutUint32(key[:], uint32(i))
			if err = s.Put(key[:], val); err != nil {
				b.Fatal(err)
			}
		}

		b.StopTimer()
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
	})

	b.Run("Batch1000", func(b *testing.B) {
		var (
			s   *kura.Store
			err error
		)

		if s, err = kura.NewStoreWithOptions(b.TempDir(), options); err != nil {
			b.Fatal(err)
		}

		b.Cleanup(func() {
			if closeErr := s.Close(); closeErr != nil {
				b.Error(closeErr)
			}
		})

		var (
			inline   = bytes.Repeat([]byte{0x1f}, benchmarkInlineSize)
			external = bytes.Repeat([]byte{0x2f}, benchmarkLogSize)
			batch    = kura.NewBatch()
			key      [benchmarkKeySize]byte
		)

		b.ResetTimer()
		for i := range b.N {
			batch.Reset()
			var base = i * durableBatchSize
			for j := range durableBatchSize {
				var k = base + j
				binary.BigEndian.PutUint32(key[:], uint32(k))
				switch k % 2 {
				case 0:
					batch.Put(key[:], inline)
				default:
					batch.Put(key[:], external)
				}
			}

			if err = s.Apply(batch); err != nil {
				b.Fatal(err)
			}
		}

		b.StopTimer()
		b.ReportMetric(float64(b.N)*durableBatchSize/b.Elapsed().Seconds(), "keys/s")
	})
}

func benchmarkKuraViewScan(b *testing.B, d benchmarkDataset, s *kura.Store, width int) {
	b.StopTimer()
	var starts = benchmarkScanStarts(len(d.mutations), width)
	b.StartTimer()
	for i := 0; i < b.N; i++ {
		var start = starts[i%len(starts)]
		if err := verifyKuraViewScan(s, d, start, start+width); err != nil {
			b.Fatal(err)
		}
	}

	b.StopTimer()
	b.ReportMetric(float64(width)*float64(b.N)/b.Elapsed().Seconds(), "keys/s")
}

func verifyKuraViewScan(s *kura.Store, d benchmarkDataset, start, end int) (err error) {
	var upper [benchmarkKeySize]byte
	binary.BigEndian.PutUint32(upper[:], uint32(end))

	var cur *kura.Cursor
	if cur, err = s.Scan(d.mutations[start].Key, upper[:]); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, cur.Close()) }()

	var index = start
	for cur.Next() {
		if index >= end || !bytes.Equal(cur.KeyView(), d.mutations[index].Key) || !bytes.Equal(cur.ValueView(), d.value(index)) {
			return fmt.Errorf("unexpected view entry at key %d", index)
		}

		index++
	}

	if err = cur.Err(); err != nil {
		return err
	}

	if index != end {
		return fmt.Errorf("read %d entries, want %d", index-start, end-start)
	}

	return nil
}
