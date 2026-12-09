package shootout

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"testing"

	"github.com/dgraph-io/badger/v4"
)

// BenchmarkBadgerMillion runs the million-key workload against BadgerDB.
func BenchmarkBadgerMillion(b *testing.B) {
	benchmarkMillion(b, openBadgerBenchmark)
}

// BenchmarkBadgerReadPaths gives the verified read workloads a BadgerDB reference.
func BenchmarkBadgerReadPaths(b *testing.B) {
	benchmarkReadPaths(b, openBadgerBenchmark)
}

// BenchmarkBadgerConcurrentPointRead measures BadgerDB point lookups at 1, 4, and 8 readers.
func BenchmarkBadgerConcurrentPointRead(b *testing.B) {
	var (
		d = makeReadBenchmarkDataset(benchmarkKeyCount, "Mixed")
		s = populateReadBenchmark(b, d, openBadgerBenchmark).(*badgerBenchmarkStore)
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
							return fmt.Errorf("badger get key %x: length %d, error %v", mut.Key, len(value), err)
						}
					}

					return nil
				}, nil, nil
			})
		})
	}
}

// BenchmarkBadgerDurableWrites measures durable single-key and 1,000-key commits on BadgerDB.
func BenchmarkBadgerDurableWrites(b *testing.B) {
	benchmarkDurableWrites(b, openBadgerBenchmark)
}

// TestBadgerBenchmarkStore verifies durable writes, reads, and scans on BadgerDB.
func TestBadgerBenchmarkStore(t *testing.T) {
	var (
		s   *badgerBenchmarkStore
		err error
	)

	if s, err = newBadgerBenchmarkStore(t.TempDir()); err != nil {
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
	if err != nil || indexBytes+logBytes <= 0 {
		t.Fatalf("sizes() = (%d, %d, %v); want total > 0", indexBytes, logBytes, err)
	}
}

func newBadgerBenchmarkStore(dir string) (s *badgerBenchmarkStore, err error) {
	if dir, err = prepareStoreDirectory(dir); err != nil {
		return nil, err
	}

	var opts = badger.DefaultOptions(dir).
		WithSyncWrites(true).
		WithLogger(nil)

	var out badgerBenchmarkStore
	out.dir = dir
	if out.db, err = badger.Open(opts); err != nil {
		return nil, fmt.Errorf("open badger database %q: %w", dir, err)
	}

	return &out, nil
}

type badgerBenchmarkStore struct {
	db  *badger.DB
	dir string
}

func (s *badgerBenchmarkStore) write(mutations []mutation) (err error) {
	if err = s.db.Update(func(txn *badger.Txn) (setErr error) {
		for _, mut := range mutations {
			if setErr = txn.Set(mut.Key, mut.Value); setErr != nil {
				return setErr
			}
		}

		return nil
	}); err != nil {
		return fmt.Errorf("commit badger benchmark batch: %w", err)
	}

	return nil
}

// Get returns a caller-owned copy after closing the read transaction.
func (s *badgerBenchmarkStore) Get(key []byte) (value []byte, err error) {
	if err = s.db.View(func(txn *badger.Txn) (getErr error) {
		var item *badger.Item
		if item, getErr = txn.Get(key); getErr != nil {
			return getErr
		}

		value, getErr = item.ValueCopy(nil)
		return getErr
	}); err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil, errNotFound
		}

		return nil, fmt.Errorf("read badger benchmark key: %w", err)
	}

	return value, nil
}

func (s *badgerBenchmarkStore) scan(start, end []byte, visit func(key, value []byte) error) (err error) {
	if err = s.db.View(func(txn *badger.Txn) (scanErr error) {
		var it = txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()

		for it.Seek(start); it.Valid(); it.Next() {
			var item = it.Item()
			if len(end) > 0 && bytes.Compare(item.Key(), end) >= 0 {
				return nil
			}

			var (
				key   = item.KeyCopy(nil)
				value []byte
			)

			if value, scanErr = item.ValueCopy(nil); scanErr != nil {
				return scanErr
			}

			if scanErr = visit(key, value); scanErr != nil {
				return scanErr
			}
		}

		return nil
	}); err != nil {
		return fmt.Errorf("scan badger benchmark range: %w", err)
	}

	return nil
}

func (s *badgerBenchmarkStore) sizes() (indexBytes, logBytes int64, err error) {
	err = filepath.WalkDir(s.dir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		if d.IsDir() {
			return nil
		}

		info, infoErr := d.Info()
		if infoErr != nil {
			return fmt.Errorf("stat badger file %q: %w", path, infoErr)
		}

		switch filepath.Ext(path) {
		case ".vlog":
			logBytes += info.Size()
		default:
			indexBytes += info.Size()
		}

		return nil
	})
	if err != nil {
		return 0, 0, err
	}

	return indexBytes, logBytes, nil
}

// Close releases the benchmark BadgerDB instance.
func (s *badgerBenchmarkStore) Close() (err error) {
	if s.db == nil {
		return nil
	}

	if err = s.db.Close(); err != nil {
		return fmt.Errorf("close badger benchmark database: %w", err)
	}

	s.db = nil
	return nil
}

func openBadgerBenchmark(dir string) (s benchmarkStore, err error) {
	var store *badgerBenchmarkStore
	if store, err = newBadgerBenchmarkStore(dir); err != nil {
		return nil, err
	}

	return store, nil
}
