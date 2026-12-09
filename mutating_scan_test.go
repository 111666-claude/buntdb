package buntdb

import (
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// fillKeys inserts n keys named key:0000..key:NNNN with value val:NNNN.
// Values are zero-padded so that lexicographic and numeric order agree.
func fillKeys(t *testing.T, db *DB, n int) {
	t.Helper()
	if err := db.Update(func(tx *Tx) error {
		for i := 0; i < n; i++ {
			key := testKey(i)
			if _, _, err := tx.Set(key, testVal(i), nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func testKey(i int) string {
	return "key:" + pad4(i)
}

func testVal(i int) string {
	return "val:" + pad4(i)
}

func pad4(i int) string {
	// n stays well below 10000 in these tests.
	switch {
	case i < 10:
		return "000" + itoa(i)
	case i < 100:
		return "00" + itoa(i)
	case i < 1000:
		return "0" + itoa(i)
	default:
		return itoa(i)
	}
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b [20]byte
	pos := len(b)
	for i > 0 {
		pos--
		b[pos] = byte('0' + i%10)
		i /= 10
	}
	return string(b[pos:])
}

// allKeys returns every key currently in the database in ascending order.
func allKeys(t *testing.T, db *DB) []string {
	t.Helper()
	var keys []string
	if err := db.View(func(tx *Tx) error {
		return tx.Ascend("", func(key, value string) bool {
			keys = append(keys, key)
			return true
		})
	}); err != nil {
		t.Fatal(err)
	}
	return keys
}

func indexKeys(t *testing.T, db *DB, name string) []string {
	t.Helper()
	var keys []string
	if err := db.View(func(tx *Tx) error {
		return tx.Ascend(name, func(key, value string) bool {
			keys = append(keys, key)
			return true
		})
	}); err != nil {
		t.Fatal(err)
	}
	return keys
}

// TestScanDeleteCurrent_AscendKeys verifies that deleting the current item from
// an AscendKeys callback still visits every item in the original range once,
// in the original order, and leaves exactly the expected keys behind.
func TestScanDeleteCurrent_AscendKeys(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const n = 200
	fillKeys(t, db, n)

	var seen []string
	if err := db.Update(func(tx *Tx) error {
		// delete every even-numbered item while ascending over the whole range.
		return tx.AscendKeys("key:*", func(key, value string) bool {
			seen = append(seen, key)
			i := parseTrailingInt(key)
			if i%2 == 0 {
				if _, err := tx.Delete(key); err != nil {
					t.Fatalf("delete %s: %v", key, err)
				}
			}
			return true
		})
	}); err != nil {
		t.Fatal(err)
	}

	// Every original item must have been visited once and in ascending order.
	if len(seen) != n {
		t.Fatalf("visited %d items, want %d", len(seen), n)
	}
	wantSeen := make([]string, n)
	for i := 0; i < n; i++ {
		wantSeen[i] = testKey(i)
	}
	if !equalStrings(seen, wantSeen) {
		t.Fatalf("visit order mismatch")
	}

	// Only the odd-numbered keys should remain, still in ascending order.
	got := allKeys(t, db)
	var want []string
	for i := 1; i < n; i += 2 {
		want = append(want, testKey(i))
	}
	if !equalStrings(got, want) {
		t.Fatalf("remaining keys mismatch.\n got=%v\nwant=%v", got, want)
	}
}

// TestScanDeleteCurrent_Descend mirrors the ascending case in reverse and also
// exercises the Descend entry point directly.
func TestScanDeleteCurrent_Descend(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const n = 200
	fillKeys(t, db, n)

	var seen []string
	if err := db.Update(func(tx *Tx) error {
		return tx.Descend("", func(key, value string) bool {
			seen = append(seen, key)
			i := parseTrailingInt(key)
			if i%2 == 0 {
				if _, err := tx.Delete(key); err != nil {
					t.Fatalf("delete %s: %v", key, err)
				}
			}
			return true
		})
	}); err != nil {
		t.Fatal(err)
	}

	if len(seen) != n {
		t.Fatalf("visited %d items, want %d", len(seen), n)
	}
	wantSeen := make([]string, n)
	for i := 0; i < n; i++ {
		wantSeen[i] = testKey(n - 1 - i)
	}
	if !equalStrings(seen, wantSeen) {
		t.Fatalf("descending visit order mismatch")
	}

	got := allKeys(t, db)
	var want []string
	for i := 1; i < n; i += 2 {
		want = append(want, testKey(i))
	}
	if !equalStrings(got, want) {
		t.Fatalf("remaining keys mismatch.\n got=%v\nwant=%v", got, want)
	}
}

// TestScanDeleteCurrent_Ranges exercises the bounded range entry points in both
// directions while deleting the cursor item, confirming the visit set matches
// the original range and deletions do not shift the boundary mid-scan.
func TestScanDeleteCurrent_Ranges(t *testing.T) {
	const n = 100
	cases := []struct {
		name string
		run  func(tx *Tx, fn func(key, val string) bool) error
		lo   int // inclusive original index
		hi   int // exclusive original index
		desc bool
	}{
		{
			"AscendRange",
			func(tx *Tx, fn func(string, string) bool) error {
				return tx.AscendRange("", testKey(20), testKey(80), fn)
			},
			20, 80, false,
		},
		{
			"AscendGreaterOrEqual",
			func(tx *Tx, fn func(string, string) bool) error {
				return tx.AscendGreaterOrEqual("", testKey(20), fn)
			},
			20, n, false,
		},
		{
			"AscendLessThan",
			func(tx *Tx, fn func(string, string) bool) error {
				return tx.AscendLessThan("", testKey(80), fn)
			},
			0, 80, false,
		},
		{
			"DescendRange",
			func(tx *Tx, fn func(string, string) bool) error {
				return tx.DescendRange("", testKey(79), testKey(19), fn)
			},
			20, 80, true,
		},
		{
			"DescendLessOrEqual",
			func(tx *Tx, fn func(string, string) bool) error {
				return tx.DescendLessOrEqual("", testKey(79), fn)
			},
			0, 80, true,
		},
		{
			"DescendGreaterThan",
			func(tx *Tx, fn func(string, string) bool) error {
				return tx.DescendGreaterThan("", testKey(19), fn)
			},
			20, n, true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, err := Open(":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			fillKeys(t, db, n)

			var seen []string
			if err := db.Update(func(tx *Tx) error {
				return tc.run(tx, func(key, val string) bool {
					seen = append(seen, key)
					if _, err := tx.Delete(key); err != nil {
						t.Fatalf("delete %s: %v", key, err)
					}
					return true
				})
			}); err != nil {
				t.Fatal(err)
			}

			wantCount := tc.hi - tc.lo
			if len(seen) != wantCount {
				t.Fatalf("%s: visited %d, want %d", tc.name, len(seen), wantCount)
			}
			wantSeen := make([]string, 0, wantCount)
			if tc.desc {
				for i := tc.hi - 1; i >= tc.lo; i-- {
					wantSeen = append(wantSeen, testKey(i))
				}
			} else {
				for i := tc.lo; i < tc.hi; i++ {
					wantSeen = append(wantSeen, testKey(i))
				}
			}
			if !equalStrings(seen, wantSeen) {
				t.Fatalf("%s: visit order mismatch.\n got=%v\nwant=%v",
					tc.name, seen, wantSeen)
			}

			// Everything in range was deleted; the rest survives.
			got := allKeys(t, db)
			want := make([]string, 0, n-wantCount)
			for i := 0; i < n; i++ {
				if i >= tc.lo && i < tc.hi {
					continue
				}
				want = append(want, testKey(i))
			}
			if !equalStrings(got, want) {
				t.Fatalf("%s: remaining keys mismatch", tc.name)
			}
		})
	}
}

// TestScanDeleteCurrent_SecondaryIndex deletes through a secondary index scan
// and asserts the keys tree, the index tree and their lengths stay consistent.
func TestScanDeleteCurrent_SecondaryIndex(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const n = 200
	if err := db.CreateIndex("vals", "key:*", IndexInt); err != nil {
		t.Fatal(err)
	}
	fillKeys(t, db, n)

	var seen []string
	if err := db.Update(func(tx *Tx) error {
		return tx.Ascend("vals", func(key, value string) bool {
			seen = append(seen, key)
			i := parseTrailingInt(key)
			if i%2 == 0 {
				if _, err := tx.Delete(key); err != nil {
					t.Fatalf("delete %s: %v", key, err)
				}
			}
			return true
		})
	}); err != nil {
		t.Fatal(err)
	}

	if len(seen) != n {
		t.Fatalf("visited %d items, want %d", len(seen), n)
	}

	// The index must contain exactly the surviving keys, ordered by value.
	idxKeys := indexKeys(t, db, "vals")
	keyKeys := allKeys(t, db)
	if !equalStrings(idxKeys, keyKeys) {
		t.Fatalf("index and keys tree diverged\n index=%v\n keys =%v",
			idxKeys, keyKeys)
	}
	var want []string
	for i := 1; i < n; i += 2 {
		want = append(want, testKey(i))
	}
	if !equalStrings(keyKeys, want) {
		t.Fatalf("surviving keys mismatch: got %d want %d", len(keyKeys), len(want))
	}
	if err := db.View(func(tx *Tx) error {
		n1, err := tx.Len()
		if err != nil {
			return err
		}
		if n1 != len(want) {
			t.Fatalf("Len %d want %d", n1, len(want))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestScanDeleteCurrent_TTL ensures expiring items keep working: deleted items
// are gone and surviving items retain their TTL metadata.
func TestScanDeleteCurrent_TTL(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const n = 100
	if err := db.Update(func(tx *Tx) error {
		for i := 0; i < n; i++ {
			opts := &SetOptions{Expires: true, TTL: time.Hour}
			if _, _, err := tx.Set(testKey(i), testVal(i), opts); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Update(func(tx *Tx) error {
		return tx.Ascend("", func(key, value string) bool {
			if parseTrailingInt(key)%2 == 0 {
				if _, err := tx.Delete(key); err != nil {
					t.Fatalf("delete %s: %v", key, err)
				}
			}
			return true
		})
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.View(func(tx *Tx) error {
		for i := 0; i < n; i++ {
			_, err := tx.TTL(testKey(i))
			if i%2 == 0 {
				if err != ErrNotFound {
					t.Fatalf("key %d should be gone, TTL err=%v", i, err)
				}
			} else if err != nil {
				t.Fatalf("key %d should survive with TTL, err=%v", i, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestScanDeleteCurrent_Rollback verifies that deletes performed during a scan
// are fully reverted when the transaction is rolled back.
func TestScanDeleteCurrent_Rollback(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const n = 100
	fillKeys(t, db, n)

	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	visited := 0
	if err := tx.Ascend("", func(key, value string) bool {
		visited++
		if _, err := tx.Delete(key); err != nil {
			t.Fatalf("delete %s: %v", key, err)
		}
		return true
	}); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if visited != n {
		t.Fatalf("visited %d want %d", visited, n)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}

	got := allKeys(t, db)
	if len(got) != n {
		t.Fatalf("after rollback expected %d keys, got %d", n, len(got))
	}
}

// TestScanDeleteCurrent_PersistReopen verifies the committed result survives a
// database reopen on disk.
func TestScanDeleteCurrent_PersistReopen(t *testing.T) {
	dir, err := os.MkdirTemp("", "buntdb-scan-delete-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "data.db")

	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	const n = 100
	fillKeys(t, db, n)

	if err := db.Update(func(tx *Tx) error {
		return tx.Ascend("", func(key, value string) bool {
			if parseTrailingInt(key)%2 == 0 {
				if _, err := tx.Delete(key); err != nil {
					t.Fatalf("delete %s: %v", key, err)
				}
			}
			return true
		})
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	got := allKeys(t, db2)
	var want []string
	for i := 1; i < n; i += 2 {
		want = append(want, testKey(i))
	}
	if !equalStrings(got, want) {
		t.Fatalf("reopened database mismatch: got %d want %d", len(got), len(want))
	}
}

// TestScanDeleteCurrent_ReadOnlyRejected ensures read-only transactions still
// reject every mutating operation, including during a scan.
func TestScanDeleteCurrent_ReadOnlyRejected(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const n = 50
	fillKeys(t, db, n)

	if err := db.View(func(tx *Tx) error {
		return tx.Ascend("", func(key, value string) bool {
			if _, err := tx.Delete(key); err != ErrTxNotWritable {
				t.Fatalf("Delete in read-only tx: got %v want %v",
					err, ErrTxNotWritable)
			}
			if _, _, err := tx.Set(key, value, nil); err != ErrTxNotWritable {
				t.Fatalf("Set in read-only tx: got %v want %v",
					err, ErrTxNotWritable)
			}
			return true
		})
	}); err != nil {
		t.Fatal(err)
	}

	// Nothing changed.
	if got := allKeys(t, db); len(got) != n {
		t.Fatalf("read-only scan mutated data: %d keys remain", len(got))
	}
}

// TestScanDeleteOtherKey verifies that deleting an item other than the cursor
// (already visited or not yet reached) still produces a single visit per
// original item because the scan reads a frozen snapshot.
func TestScanDeleteOtherKey(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const n = 100
	fillKeys(t, db, n)

	var seen []string
	if err := db.Update(func(tx *Tx) error {
		return tx.Ascend("", func(key, value string) bool {
			seen = append(seen, key)
			i := parseTrailingInt(key)
			// From the first item, delete a key far ahead that the snapshot
			// will still surface, plus re-deleting the current key is a no-op
			// once it has been removed.
			if i == 0 {
				if _, err := tx.Delete(testKey(n - 1)); err != nil {
					t.Fatal(err)
				}
				if _, err := tx.Delete(key); err != nil {
					t.Fatal(err)
				}
			}
			return true
		})
	}); err != nil {
		t.Fatal(err)
	}

	// The frozen snapshot still yields every original key exactly once.
	if len(seen) != n {
		t.Fatalf("visited %d want %d", len(seen), n)
	}
	wantSeen := make([]string, n)
	for i := 0; i < n; i++ {
		wantSeen[i] = testKey(i)
	}
	if !equalStrings(seen, wantSeen) {
		t.Fatalf("visit order mismatch")
	}

	got := allKeys(t, db)
	var want []string
	for i := 1; i < n-1; i++ {
		want = append(want, testKey(i))
	}
	if !equalStrings(got, want) {
		t.Fatalf("remaining keys mismatch: got %d want %d", len(got), len(want))
	}
}

// TestScanDeleteCurrent_EarlyStop ensures stopping the iterator early leaves a
// consistent database and only deletes the items actually visited.
func TestScanDeleteCurrent_EarlyStop(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const n = 100
	const stop = 25
	fillKeys(t, db, n)

	visited := 0
	if err := db.Update(func(tx *Tx) error {
		return tx.Ascend("", func(key, value string) bool {
			if _, err := tx.Delete(key); err != nil {
				t.Fatal(err)
			}
			visited++
			return visited < stop
		})
	}); err != nil {
		t.Fatal(err)
	}
	if visited != stop {
		t.Fatalf("visited %d want %d", visited, stop)
	}
	got := allKeys(t, db)
	if len(got) != n-stop {
		t.Fatalf("expected %d remaining, got %d", n-stop, len(got))
	}
	for i, key := range got {
		if key != testKey(stop+i) {
			t.Fatalf("unexpected surviving key at %d: %s", i, key)
		}
	}
}

// TestScanDeleteCurrent_Nested verifies that an inner scan started from within
// an outer scan shares the frozen view: neither mutates the tree until the
// outermost scan completes, and all buffered deletes are applied exactly once.
func TestScanDeleteCurrent_Nested(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const n = 100
	fillKeys(t, db, n)

	var outerSeen, innerSeen []string
	if err := db.Update(func(tx *Tx) error {
		return tx.Ascend("", func(outerKey, _ string) bool {
			outerSeen = append(outerSeen, outerKey)
			oi := parseTrailingInt(outerKey)
			if oi == 10 {
				// Kick off a full inner scan from the middle of the outer one.
				// Deleting here must not disturb the outer iteration.
				if err := tx.Ascend("", func(innerKey, _ string) bool {
					innerSeen = append(innerSeen, innerKey)
					ii := parseTrailingInt(innerKey)
					if ii%5 == 0 {
						if _, err := tx.Delete(innerKey); err != nil {
							t.Fatalf("inner delete %s: %v", innerKey, err)
						}
					}
					return true
				}); err != nil {
					t.Fatalf("inner scan: %v", err)
				}
			}
			// The outer scan also deletes a disjoint set (multiples of 7 that
			// are not multiples of 5) to exercise buffering from both levels.
			if oi%7 == 0 && oi%5 != 0 {
				if _, err := tx.Delete(outerKey); err != nil {
					t.Fatalf("outer delete %s: %v", outerKey, err)
				}
			}
			return true
		})
	}); err != nil {
		t.Fatal(err)
	}

	// The outer scan must still have walked every original item once.
	if len(outerSeen) != n {
		t.Fatalf("outer visited %d, want %d", len(outerSeen), n)
	}
	// The inner scan started once and also saw the full, frozen tree.
	if len(innerSeen) != n {
		t.Fatalf("inner visited %d, want %d", len(innerSeen), n)
	}

	// Surviving keys are those divisible by neither 5 nor 7.
	got := allKeys(t, db)
	var want []string
	for i := 0; i < n; i++ {
		if i%5 != 0 && i%7 != 0 {
			want = append(want, testKey(i))
		}
	}
	if !equalStrings(got, want) {
		t.Fatalf("nested delete result mismatch: got %d keys, want %d",
			len(got), len(want))
	}
}

// TestScanDeleteCurrent_DeleteAllRejected confirms DeleteAll remains forbidden
// while a scan is active even though plain Delete is now allowed.
func TestScanDeleteCurrent_DeleteAllRejected(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const n = 20
	fillKeys(t, db, n)

	if err := db.Update(func(tx *Tx) error {
		return tx.Ascend("", func(key, value string) bool {
			if err := tx.DeleteAll(); err != ErrTxIterating {
				t.Fatalf("DeleteAll during scan: got %v want %v",
					err, ErrTxIterating)
			}
			return false
		})
	}); err != nil {
		t.Fatal(err)
	}
	if got := allKeys(t, db); len(got) != n {
		t.Fatalf("rejected DeleteAll must not mutate data, got %d keys", len(got))
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func parseTrailingInt(key string) int {
	// keys look like "key:0042"; strip up to and including the colon.
	idx := -1
	for i := len(key) - 1; i >= 0; i-- {
		if key[i] == ':' {
			idx = i
			break
		}
	}
	if idx < 0 {
		return -1
	}
	n := 0
	for _, c := range key[idx+1:] {
		n = n*10 + int(c-'0')
	}
	return n
}

// TestStressScanDelete runs many randomized trials over both the keys tree and
// a secondary index, in both directions, deleting an arbitrary subset of keys.
// It asserts every original item is visited once in the correct order and that
// the keys tree and index end up with exactly the surviving items.
func TestStressScanDelete(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.CreateIndex("vals", "key:*", IndexInt); err != nil {
		t.Fatal(err)
	}
	const n = 500
	const trials = 60
	for trial := 0; trial < trials; trial++ {
		if err := db.Update(func(tx *Tx) error {
			for i := 0; i < n; i++ {
				if _, _, e := tx.Set(testKey(i), testVal(i), nil); e != nil {
					return e
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}

		del := make(map[int]bool)
		for i := 0; i < n; i++ {
			if rand.Intn(2) == 0 {
				del[i] = true
			}
		}

		useIndex := trial%2 == 0
		desc := trial%3 == 0
		var seen []string
		err := db.Update(func(tx *Tx) error {
			iter := func(key, val string) bool {
				seen = append(seen, key)
				i := parseTrailingInt(key)
				if del[i] {
					if _, e := tx.Delete(key); e != nil {
						t.Fatal(e)
					}
				}
				return true
			}
			if useIndex {
				if desc {
					return tx.Descend("vals", iter)
				}
				return tx.Ascend("vals", iter)
			}
			if desc {
				return tx.Descend("", iter)
			}
			return tx.Ascend("", iter)
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(seen) != n {
			t.Fatalf("trial %d: visited %d want %d", trial, len(seen), n)
		}

		prev := -1
		if desc {
			prev = n
		}
		for _, k := range seen {
			cur := parseTrailingInt(k)
			if desc {
				if cur >= prev {
					t.Fatalf("trial %d: bad descending order", trial)
				}
			} else if cur <= prev {
				t.Fatalf("trial %d: bad ascending order", trial)
			}
			prev = cur
		}

		got := allKeys(t, db)
		if !equalStrings(got, indexKeys(t, db, "vals")) {
			t.Fatalf("trial %d: keys tree and index diverged", trial)
		}
		var want []string
		for i := 0; i < n; i++ {
			if !del[i] {
				want = append(want, testKey(i))
			}
		}
		if !equalStrings(got, want) {
			t.Fatalf("trial %d: survivors mismatch got %d want %d",
				trial, len(got), len(want))
		}
	}
}
