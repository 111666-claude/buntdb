package buntdb

import (
	"testing"
)

// Benchmark_Ascend_DeleteHalf fills an in-memory database with 20000 keys and
// measures one scan-delete operation: a write transaction that scans every item
// while deleting the 10000 even-numbered keys. Refilling the database between
// operations is setup work and is excluded from the timing and allocation
// measurements. Run the benchmark with -count=5 (5 repetitions of 2 rounds) to
// match the workload described in the project requirements.
func Benchmark_Ascend_DeleteHalf(b *testing.B) {
	benchScanDelete(b, true)
}

// Benchmark_Descend_DeleteHalf is the descending-order counterpart of
// Benchmark_Ascend_DeleteHalf.
func Benchmark_Descend_DeleteHalf(b *testing.B) {
	benchScanDelete(b, false)
}

func benchScanDelete(b *testing.B, asc bool) {
	const n = 20000
	const deleteEvery = 2 // delete 10000 of the 20000 items

	db, err := Open(":memory:")
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	keys := make([]string, n)
	for i := 0; i < n; i++ {
		keys[i] = testUint64Hex(uint64(i))
	}

	fill := func() {
		if err := db.Update(func(tx *Tx) error {
			for i := 0; i < n; i++ {
				if _, _, err := tx.Set(keys[i], "v", nil); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}

	b.StopTimer()
	b.ReportAllocs()
	fill()
	for i := 0; i < b.N; i++ {
		b.StartTimer()
		deleted := 0
		visited := 0
		err := db.Update(func(tx *Tx) error {
			iter := func(key, value string) bool {
				visited++
				if textHexUint64(key)%deleteEvery == 0 {
					if _, err := tx.Delete(key); err != nil {
						b.Fatalf("delete %s: %v", key, err)
					}
					deleted++
				}
				return true
			}
			if asc {
				return tx.Ascend("", iter)
			}
			return tx.Descend("", iter)
		})
		b.StopTimer()
		if err != nil {
			b.Fatal(err)
		}
		if visited != n {
			b.Fatalf("visited %d, want %d", visited, n)
		}
		if deleted != n/deleteEvery {
			b.Fatalf("deleted %d, want %d", deleted, n/deleteEvery)
		}
		// Restore the full dataset for the next operation.
		fill()
	}
}
