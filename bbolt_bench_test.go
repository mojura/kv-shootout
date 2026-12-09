package shootout

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"go.etcd.io/bbolt"
)

const benchmarkBucket = "keys"

// BenchmarkBoltMillion runs the million-key workload against bbolt.
func BenchmarkBoltMillion(b *testing.B) {
	benchmarkMillion(b, openBoltBenchmark)
}

// BenchmarkBoltReadPaths gives the verified read workloads a bbolt reference.
func BenchmarkBoltReadPaths(b *testing.B) {
	benchmarkReadPaths(b, openBoltBenchmark)
}

// BenchmarkBoltConcurrentPointRead measures bbolt point lookups at 1, 4, and 8 readers.
func BenchmarkBoltConcurrentPointRead(b *testing.B) {
	var (
		d = makeReadBenchmarkDataset(benchmarkKeyCount, "Mixed")
		s = populateReadBenchmark(b, d, openBoltBenchmark).(*boltBenchmarkStore)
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
							return fmt.Errorf("bbolt get key %x: length %d, error %v", mut.Key, len(value), err)
						}
					}

					return nil
				}, nil, nil
			})
		})
	}
}

// BenchmarkBoltDurableWrites measures durable single-key and 1,000-key commits on bbolt.
func BenchmarkBoltDurableWrites(b *testing.B) {
	benchmarkDurableWrites(b, openBoltBenchmark)
}

// TestBoltBenchmarkStore verifies durable writes, reads, and scans on bbolt.
func TestBoltBenchmarkStore(t *testing.T) {
	var (
		s   *boltBenchmarkStore
		err error
	)

	if s, err = newBoltBenchmarkStore(t.TempDir()); err != nil {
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
	if err != nil || indexBytes <= 0 || logBytes != 0 {
		t.Fatalf("sizes() = (%d, %d, %v); want (>0, 0, nil)", indexBytes, logBytes, err)
	}
}

func newBoltBenchmarkStore(dir string) (s *boltBenchmarkStore, err error) {
	if dir, err = prepareStoreDirectory(dir); err != nil {
		return nil, err
	}

	var out boltBenchmarkStore
	out.path = filepath.Join(dir, "bolt.db")
	if out.db, err = bbolt.Open(out.path, 0o600, nil); err != nil {
		return nil, fmt.Errorf("open bbolt database: %w", err)
	}

	if err = out.createBucket(); err != nil {
		return nil, errors.Join(err, out.Close())
	}

	return &out, nil
}

type boltBenchmarkStore struct {
	db   *bbolt.DB
	path string
}

func (s *boltBenchmarkStore) createBucket() (err error) {
	if err = s.db.Update(func(tx *bbolt.Tx) (createErr error) {
		_, createErr = tx.CreateBucket([]byte(benchmarkBucket))
		return createErr
	}); err != nil {
		return fmt.Errorf("create bbolt benchmark bucket: %w", err)
	}

	return nil
}

func (s *boltBenchmarkStore) write(mutations []mutation) (err error) {
	if err = s.db.Update(func(tx *bbolt.Tx) (putErr error) {
		var bucket = tx.Bucket([]byte(benchmarkBucket))
		for _, mut := range mutations {
			if putErr = bucket.Put(mut.Key, mut.Value); putErr != nil {
				return putErr
			}
		}

		return nil
	}); err != nil {
		return fmt.Errorf("commit bbolt benchmark batch: %w", err)
	}

	return nil
}

// Get returns a caller-owned copy after closing the read transaction.
func (s *boltBenchmarkStore) Get(key []byte) (value []byte, err error) {
	if err = s.db.View(func(tx *bbolt.Tx) error {
		value = bytes.Clone(tx.Bucket([]byte(benchmarkBucket)).Get(key))
		return nil
	}); err != nil {
		return nil, fmt.Errorf("read bbolt benchmark key: %w", err)
	}

	if value == nil {
		return nil, errNotFound
	}

	return value, nil
}

func (s *boltBenchmarkStore) scan(start, end []byte, visit func(key, value []byte) error) (err error) {
	if err = s.db.View(func(tx *bbolt.Tx) (scanErr error) {
		var cursor = tx.Bucket([]byte(benchmarkBucket)).Cursor()
		for key, value := cursor.Seek(start); key != nil && bytes.Compare(key, end) < 0; key, value = cursor.Next() {
			if scanErr = visit(bytes.Clone(key), bytes.Clone(value)); scanErr != nil {
				return scanErr
			}
		}

		return nil
	}); err != nil {
		return fmt.Errorf("scan bbolt benchmark range: %w", err)
	}

	return nil
}

func (s *boltBenchmarkStore) sizes() (indexBytes, logBytes int64, err error) {
	if indexBytes, err = benchmarkFileSize(s.path); err != nil {
		return 0, 0, err
	}

	return indexBytes, 0, nil
}

// Close releases the benchmark database.
func (s *boltBenchmarkStore) Close() (err error) {
	if s.db == nil {
		return nil
	}

	if err = s.db.Close(); err != nil {
		return fmt.Errorf("close bbolt benchmark database: %w", err)
	}

	s.db = nil
	return nil
}

func openBoltBenchmark(dir string) (s benchmarkStore, err error) {
	var store *boltBenchmarkStore
	if store, err = newBoltBenchmarkStore(dir); err != nil {
		return nil, err
	}

	return store, nil
}
