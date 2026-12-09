package shootout

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

const (
	benchmarkKeyCount   = 1_000_000
	benchmarkKeySize    = 4
	benchmarkInlineSize = 32
	benchmarkLogSize    = 512
	benchmarkBatchSize  = 4_096
	benchmarkPointCount = 65_536
	benchmarkScanCount  = 256
	benchmarkSeed       = 1
	durableBatchSize    = 1_000
)

const (
	benchmarkGetInline = iota
	benchmarkGetExternal
	benchmarkGetMiss
)

var errNotFound = errors.New("key not found")

type mutation struct {
	Key   []byte
	Value []byte
}

type benchmarkOpener func(dir string) (benchmarkStore, error)

type benchmarkStore interface {
	write([]mutation) error
	Get([]byte) ([]byte, error)
	scan(start, end []byte, visit func(key, value []byte) error) error
	sizes() (indexBytes, logBytes int64, err error)
	Close() error
}

type concurrentWorkerFactory func(workerID int) (run func(ops int, trace []int) error, cleanup func(), err error)

func makeBenchmarkDataset(shuffle bool) (d benchmarkDataset) {
	d.inline = bytes.Repeat([]byte{0x1f}, benchmarkInlineSize)
	d.external = bytes.Repeat([]byte{0x2f}, benchmarkLogSize)
	d.mutations = make([]mutation, benchmarkKeyCount)

	var keys = make([][benchmarkKeySize]byte, benchmarkKeyCount)
	for i := range keys {
		binary.BigEndian.PutUint32(keys[i][:], uint32(i))
		d.mutations[i] = mutation{Key: keys[i][:], Value: d.value(i)}
	}

	if shuffle {
		rng := rand.New(rand.NewSource(benchmarkSeed))
		rng.Shuffle(len(d.mutations), func(i, j int) {
			d.mutations[i], d.mutations[j] = d.mutations[j], d.mutations[i]
		})
	}

	return d
}

func makeReadBenchmarkDataset(size int, layout string) (d benchmarkDataset) {
	d.inline = bytes.Repeat([]byte{0x1f}, benchmarkInlineSize)
	d.external = bytes.Repeat([]byte{0x2f}, benchmarkLogSize)
	switch layout {
	case "Inline":
		d.external = d.inline
	case "External":
		d.inline = d.external
	}

	d.mutations = make([]mutation, size)
	var keys = make([][benchmarkKeySize]byte, size)
	for i := range keys {
		binary.BigEndian.PutUint32(keys[i][:], uint32(i))
		d.mutations[i] = mutation{Key: keys[i][:], Value: d.value(i)}
	}

	return d
}

type benchmarkDataset struct {
	inline    []byte
	external  []byte
	mutations []mutation
}

func (d benchmarkDataset) value(key int) (value []byte) {
	switch key % 2 {
	case 0:
		return d.inline
	default:
		return d.external
	}
}

func (d benchmarkDataset) populate(b *testing.B, s benchmarkStore) {
	b.Helper()
	for start := 0; start < len(d.mutations); start += benchmarkBatchSize {
		var end = min(start+benchmarkBatchSize, len(d.mutations))
		if err := s.write(d.mutations[start:end]); err != nil {
			b.Fatalf("write keys at workload positions [%d, %d): %v", start, end, err)
		}
	}
}

func (d benchmarkDataset) measureWrites(b *testing.B, open benchmarkOpener) {
	var (
		dir        = filepath.Join(b.TempDir(), "store")
		indexBytes int64
		logBytes   int64
	)

	for range b.N {
		indexBytes, logBytes = d.measureWrite(b, dir, open)
	}

	const rawBytes = benchmarkKeyCount*benchmarkKeySize + benchmarkKeyCount/2*(benchmarkInlineSize+benchmarkLogSize)
	b.ReportMetric(float64(b.N)*benchmarkKeyCount/b.Elapsed().Seconds(), "writes/s")
	b.ReportMetric(float64(indexBytes), "index-B")
	b.ReportMetric(float64(logBytes), "log-B")
	b.ReportMetric(float64(indexBytes+logBytes), "total-B")
	b.ReportMetric(rawBytes, "raw-B")
	b.ReportMetric(100*float64(indexBytes)/rawBytes, "index/raw-%")
}

func (d benchmarkDataset) measureWrite(b *testing.B, dir string, open benchmarkOpener) (indexBytes, logBytes int64) {
	var (
		s   benchmarkStore
		err error
	)

	if s, err = open(dir); err != nil {
		b.Fatalf("open store: %v", err)
	}
	defer func() {
		if closeErr := s.Close(); closeErr != nil {
			b.Errorf("close store: %v", closeErr)
		}

		if removeErr := os.RemoveAll(dir); removeErr != nil {
			b.Errorf("remove store at %q: %v", dir, removeErr)
		}
	}()

	b.StartTimer()
	d.populate(b, s)
	b.StopTimer()

	if indexBytes, logBytes, err = s.sizes(); err != nil {
		b.Fatal(err)
	}

	return indexBytes, logBytes
}

func (d benchmarkDataset) measureReads(b *testing.B, open benchmarkOpener) {
	var (
		s   benchmarkStore
		err error
	)

	if s, err = open(b.TempDir()); err != nil {
		b.Fatalf("open store: %v", err)
	}
	defer func() {
		if closeErr := s.Close(); closeErr != nil {
			b.Errorf("close store: %v", closeErr)
		}
	}()

	d.populate(b, s)
	b.Run("Point", func(sub *testing.B) { d.measurePoints(sub, s) })
	b.Run("Scan100", func(sub *testing.B) { d.measureScans(sub, s, 100) })
	b.Run("Scan1000", func(sub *testing.B) { d.measureScans(sub, s, 1_000) })
}

func (d benchmarkDataset) measurePoints(b *testing.B, s benchmarkStore) {
	b.StopTimer()
	rng := rand.New(rand.NewSource(benchmarkSeed))
	var points = make([]int, benchmarkPointCount)
	for i := range points {
		points[i] = rng.Intn(benchmarkKeyCount)
	}

	var latencies = make([]time.Duration, len(points))
	b.StartTimer()
	for range b.N {
		for i, key := range points {
			var query = d.mutations[key].Key
			start := time.Now()
			value, err := s.Get(query)
			latencies[i] = time.Since(start)
			if err != nil || !bytes.Equal(value, d.value(key)) {
				b.Fatalf("get key %d: length %d, error %v", key, len(value), err)
			}
		}
	}

	b.StopTimer()
	slices.Sort(latencies)
	b.ReportMetric(float64(latencies[(len(latencies)*50+99)/100-1].Nanoseconds()), "p50-ns")
	b.ReportMetric(float64(latencies[(len(latencies)*99+99)/100-1].Nanoseconds()), "p99-ns")
}

func (d benchmarkDataset) measureScans(b *testing.B, s benchmarkStore, width int) {
	b.StopTimer()
	rng := rand.New(rand.NewSource(benchmarkSeed))
	var starts [benchmarkScanCount]int
	for i := range starts {
		starts[i] = rng.Intn(benchmarkKeyCount - width + 1)
	}

	b.StartTimer()
	for range b.N {
		for _, start := range starts {
			if err := d.scan(s, start, start+width); err != nil {
				b.Fatalf("scan keys [%d, %d): %v", start, start+width, err)
			}
		}
	}

	b.StopTimer()
	var scansPerSecond = float64(b.N) * benchmarkScanCount / b.Elapsed().Seconds()
	b.ReportMetric(scansPerSecond, "scans/s")
	b.ReportMetric(scansPerSecond*float64(width), "keys/s")
}

func (d benchmarkDataset) scan(s benchmarkStore, start, end int) (err error) {
	var upper [benchmarkKeySize]byte
	binary.BigEndian.PutUint32(upper[:], uint32(end))

	var key = start
	if err = s.scan(d.mutations[start].Key, upper[:], func(k, v []byte) error {
		if key >= end || !bytes.Equal(k, d.mutations[key].Key) || !bytes.Equal(v, d.value(key)) {
			return fmt.Errorf("unexpected entry at key %d", key)
		}

		key++
		return nil
	}); err != nil {
		return err
	}

	if key != end {
		return fmt.Errorf("read %d entries, want %d", key-start, end-start)
	}

	return nil
}

func benchmarkMillion(b *testing.B, open benchmarkOpener) {
	b.Run("SequentialWrite", func(sub *testing.B) {
		sub.StopTimer()
		var d = makeBenchmarkDataset(false)
		d.measureWrites(sub, open)
	})
	b.Run("RandomWrite", func(sub *testing.B) {
		sub.StopTimer()
		var d = makeBenchmarkDataset(true)
		d.measureWrites(sub, open)
	})
	b.Run("Read", func(sub *testing.B) {
		sub.StopTimer()
		var d = makeBenchmarkDataset(false)
		d.measureReads(sub, open)
	})
}

func benchmarkReadPaths(b *testing.B, open benchmarkOpener) {
	for _, size := range []struct {
		name string
		keys int
	}{{"Small", benchmarkBatchSize}, {"Million", benchmarkKeyCount}} {
		b.Run(size.name, func(b *testing.B) {
			for _, layout := range []string{"Mixed", "Inline", "External"} {
				b.Run(layout, func(b *testing.B) {
					var (
						d = makeReadBenchmarkDataset(size.keys, layout)
						s = populateReadBenchmark(b, d, open)
					)

					if layout == "Mixed" {
						b.Run("GetInline", func(b *testing.B) { benchmarkGet(b, d, s, benchmarkGetInline) })
						b.Run("GetExternal", func(b *testing.B) { benchmarkGet(b, d, s, benchmarkGetExternal) })
						b.Run("GetMiss", func(b *testing.B) { benchmarkGet(b, d, s, benchmarkGetMiss) })
					}

					b.Run("Scan100", func(b *testing.B) { benchmarkScanPath(b, d, s, 100) })
					b.Run("Scan1000", func(b *testing.B) { benchmarkScanPath(b, d, s, 1_000) })
				})
			}
		})
	}
}

func populateReadBenchmark(b *testing.B, d benchmarkDataset, open benchmarkOpener) (s benchmarkStore) {
	b.Helper()
	var err error
	if s, err = open(b.TempDir()); err != nil {
		b.Fatal(err)
	}

	b.Cleanup(func() {
		if closeErr := s.Close(); closeErr != nil {
			b.Error(closeErr)
		}
	})

	d.populate(b, s)
	return s
}

func benchmarkGet(b *testing.B, d benchmarkDataset, s benchmarkStore, kind int) {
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

	b.StartTimer()
	for i := 0; i < b.N; i++ {
		var q = i % len(queries)
		value, err := s.Get(queries[q])
		switch kind {
		case benchmarkGetMiss:
			if !errors.Is(err, errNotFound) || value != nil {
				b.Fatalf("get missing key %x: %x, %v", queries[q], value, err)
			}
		default:
			if err != nil || !bytes.Equal(value, values[q]) {
				b.Fatalf("get key %x: length %d, error %v", queries[q], len(value), err)
			}
		}
	}
}

func benchmarkScanStarts(size, width int) (starts [benchmarkScanCount]int) {
	rng := rand.New(rand.NewSource(benchmarkSeed))
	for i := range starts {
		starts[i] = rng.Intn(size - width + 1)
	}

	return starts
}

func benchmarkScanPath(b *testing.B, d benchmarkDataset, s benchmarkStore, width int) {
	b.StopTimer()
	var starts = benchmarkScanStarts(len(d.mutations), width)
	b.StartTimer()
	for i := 0; i < b.N; i++ {
		var start = starts[i%len(starts)]
		if err := d.scan(s, start, start+width); err != nil {
			b.Fatal(err)
		}
	}

	b.StopTimer()
	b.ReportMetric(float64(width)*float64(b.N)/b.Elapsed().Seconds(), "keys/s")
}

func makeBenchmarkPointTrace(size, count int) (trace []int) {
	rng := rand.New(rand.NewSource(benchmarkSeed))
	trace = make([]int, count)
	for i := range trace {
		trace[i] = rng.Intn(size)
	}

	return trace
}

func benchmarkConcurrentPointRead(b *testing.B, d benchmarkDataset, goroutines int, makeWorker concurrentWorkerFactory) {
	b.StopTimer()
	var (
		trace = makeBenchmarkPointTrace(len(d.mutations), benchmarkPointCount)
		start = make(chan struct{})
		errs  = make([]error, goroutines)
		ready sync.WaitGroup
		done  sync.WaitGroup
	)

	ready.Add(goroutines)
	done.Add(goroutines)

	for w := range goroutines {
		var ops = b.N / goroutines
		if w < b.N%goroutines {
			ops++
		}

		go func(id, count int) {
			defer done.Done()
			run, cleanup, err := makeWorker(id)
			if cleanup != nil {
				defer cleanup()
			}

			ready.Done()
			<-start
			if err != nil {
				errs[id] = err
				return
			}

			errs[id] = run(count, trace)
		}(w, ops)
	}

	ready.Wait()
	b.StartTimer()
	close(start)
	done.Wait()
	b.StopTimer()

	for _, err := range errs {
		if err != nil {
			b.Fatal(err)
		}
	}

	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "reads/s")
}

func benchmarkDurableWrites(b *testing.B, open benchmarkOpener) {
	b.Run("SinglePut", func(b *testing.B) {
		var (
			s   benchmarkStore
			err error
		)

		if s, err = open(b.TempDir()); err != nil {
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
			mut = []mutation{{Key: key[:], Value: val}}
		)

		b.ResetTimer()
		for i := range b.N {
			binary.BigEndian.PutUint32(key[:], uint32(i))
			if err = s.write(mut); err != nil {
				b.Fatal(err)
			}
		}

		b.StopTimer()
		b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
	})

	b.Run("Batch1000", func(b *testing.B) {
		var (
			s   benchmarkStore
			err error
		)

		if s, err = open(b.TempDir()); err != nil {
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
			keys     = make([][benchmarkKeySize]byte, durableBatchSize)
			muts     = make([]mutation, durableBatchSize)
		)

		for j := range durableBatchSize {
			muts[j].Key = keys[j][:]
		}

		b.ResetTimer()
		for i := range b.N {
			var base = i * durableBatchSize
			for j := range durableBatchSize {
				var k = base + j
				binary.BigEndian.PutUint32(keys[j][:], uint32(k))
				switch k % 2 {
				case 0:
					muts[j].Value = inline
				default:
					muts[j].Value = external
				}
			}

			if err = s.write(muts); err != nil {
				b.Fatal(err)
			}
		}

		b.StopTimer()
		b.ReportMetric(float64(b.N)*durableBatchSize/b.Elapsed().Seconds(), "keys/s")
	})
}

func prepareStoreDirectory(path string) (dir string, err error) {
	if dir, err = filepath.Abs(path); err != nil {
		return "", fmt.Errorf("resolve store directory: %w", err)
	}

	if err = os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return "", fmt.Errorf("create store directory %q: %w", dir, err)
	}

	return dir, nil
}

func benchmarkFileSize(path string) (size int64, err error) {
	var info os.FileInfo
	if info, err = os.Stat(path); err != nil {
		return 0, fmt.Errorf("stat benchmark file %q: %w", path, err)
	}

	return info.Size(), nil
}
