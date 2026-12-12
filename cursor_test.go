package buntdb

import (
	"os"
	"testing"
	"time"
)

// collectRange runs a single, non-paginated range scan and returns the
// expected ordered sequence for the given options.
func collectRange(tx *Tx, opts PageOptions) []KV {
	var out []KV
	iter := func(key, value string) bool {
		out = append(out, KV{Key: key, Value: value})
		return true
	}
	var err error
	if opts.Descend {
		switch {
		case opts.GreaterOrEqual != "" && opts.LessThan != "":
			err = tx.DescendRange(opts.Index, opts.LessThan, opts.GreaterOrEqual, iter)
		case opts.GreaterOrEqual != "":
			err = tx.DescendGreaterThan(opts.Index, opts.GreaterOrEqual, iter)
		case opts.LessThan != "":
			err = tx.DescendLessOrEqual(opts.Index, opts.LessThan, iter)
		default:
			err = tx.Descend(opts.Index, iter)
		}
	} else {
		switch {
		case opts.GreaterOrEqual != "" && opts.LessThan != "":
			err = tx.AscendRange(opts.Index, opts.GreaterOrEqual, opts.LessThan, iter)
		case opts.GreaterOrEqual != "":
			err = tx.AscendGreaterOrEqual(opts.Index, opts.GreaterOrEqual, iter)
		case opts.LessThan != "":
			err = tx.AscendLessThan(opts.Index, opts.LessThan, iter)
		default:
			err = tx.Ascend(opts.Index, iter)
		}
	}
	if err != nil {
		panic(err)
	}
	return out
}

func pageAll(t *testing.T, db *DB, opts PageOptions, pageSize int,
	start Cursor) ([]KV, Cursor) {
	t.Helper()
	var got []KV
	cursor := start
	for {
		var page []KV
		err := db.View(func(tx *Tx) error {
			var e error
			page, cursor, e = tx.ReadPage(opts, pageSize, cursor)
			return e
		})
		if err != nil {
			t.Fatal(err)
		}
		if page == nil {
			t.Fatal("ReadPage returned a nil slice")
		}
		if len(page) == 0 {
			return got, cursor
		}
		got = append(got, page...)
	}
}

func assertKVEqual(t *testing.T, want, got []KV, label string) {
	t.Helper()
	if len(want) != len(got) {
		t.Fatalf("%s: length mismatch: want %d items %v, got %d items %v",
			label, len(want), want, len(got), got)
	}
	for i := range want {
		if want[i] != got[i] {
			t.Fatalf("%s: item %d mismatch: want %+v, got %+v",
				label, i, want[i], got[i])
		}
	}
}

// testClosePath closes a database opened on a custom path and removes the
// file. The shared testReOpen helper always opens data.db, so tests that own
// their own path close it explicitly.
func testClosePath(db *DB, path string) {
	_ = db.Close()
	_ = os.RemoveAll(path)
}

// TestReadPageMatchesRangeScan is acceptance gate #1: paginated results must
// equal the stable list produced by a single range query, in every direction,
// tree, and range combination. The fixed sequence includes ascending keys and
// duplicate indexed values.
func TestReadPageMatchesRangeScan(t *testing.T) {
	db := testOpen(t)
	defer testClose(db)

	if err := db.Update(func(tx *Tx) error {
		if err := tx.CreateIndex("ages", "*", IndexInt); err != nil {
			return err
		}
		// Deliberately include duplicate values to exercise the key tie
		// breaker in the index ordering.
		set := []struct{ k, v string }{
			{"k1", "3"}, {"k2", "1"}, {"k3", "2"},
			{"k4", "1"}, {"k5", "2"}, {"k6", "10"},
			{"k7", "3"}, {"k8", "20"}, {"k9", "1"},
		}
		for _, kv := range set {
			if _, _, err := tx.Set(kv.k, kv.v, nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	cases := []PageOptions{
		{Index: ""},
		{Index: "", GreaterOrEqual: "k2", LessThan: "k8"},
		{Index: "", GreaterOrEqual: "k3"},
		{Index: "", LessThan: "k5"},
		{Index: "", Descend: true},
		{Index: "", GreaterOrEqual: "k2", LessThan: "k8", Descend: true},
		{Index: "", GreaterOrEqual: "k3", Descend: true},
		{Index: "", LessThan: "k5", Descend: true},
		{Index: "ages"},
		{Index: "ages", GreaterOrEqual: "2", LessThan: "10"},
		{Index: "ages", GreaterOrEqual: "2"},
		{Index: "ages", LessThan: "10"},
		{Index: "ages", Descend: true},
		{Index: "ages", GreaterOrEqual: "2", LessThan: "10", Descend: true},
		{Index: "ages", GreaterOrEqual: "2", Descend: true},
		{Index: "ages", LessThan: "10", Descend: true},
	}
	pageSizes := []int{1, 2, 3, 5, 100}

	for _, opts := range cases {
		var want []KV
		if err := db.View(func(tx *Tx) error {
			want = collectRange(tx, opts)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		for _, size := range pageSizes {
			got, _ := pageAll(t, db, opts, size, Cursor{})
			assertKVEqual(t, want, got,
				"range scan vs pagination")
		}
	}
}

// TestReadPageDuplicateValueBounds pins the bound inclusivity rules on an index
// with many items sharing one indexed value. These are the cases where the
// keyless limit items used by the descending scans matter: the whole value
// group of an exclusive bound must be dropped together, while an inclusive
// bound keeps it. Every result must equal the matching single range query.
func TestReadPageDuplicateValueBounds(t *testing.T) {
	db := testOpen(t)
	defer testClose(db)
	if err := db.Update(func(tx *Tx) error {
		if err := tx.CreateIndex("ages", "*", IndexInt); err != nil {
			return err
		}
		for _, kv := range []struct{ k, v string }{
			{"a", "5"}, {"b", "5"}, {"c", "5"}, {"d", "6"}, {"e", "4"},
		} {
			if _, _, err := tx.Set(kv.k, kv.v, nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	cases := []PageOptions{
		// Strictly greater than 5 keeps only value 6.
		{Index: "ages", Descend: true, GreaterOrEqual: "5"},
		// Less than or equal to 5 keeps the whole 5 group and value 4.
		{Index: "ages", Descend: true, LessThan: "5"},
		// Open range (4, 6): the 5 group stays, the 4 group is excluded.
		{Index: "ages", Descend: true, GreaterOrEqual: "4", LessThan: "6"},
		// Open range (5, 7): the 5 group is excluded on the lower bound.
		{Index: "ages", Descend: true, GreaterOrEqual: "5", LessThan: "7"},
	}
	for _, opts := range cases {
		var want []KV
		if err := db.View(func(tx *Tx) error {
			want = collectRange(tx, opts)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		for _, size := range []int{1, 2, 10} {
			got, _ := pageAll(t, db, opts, size, Cursor{})
			assertKVEqual(t, want, got, "duplicate value bounds")
		}
	}
}

// TestReadPagePageSizeBounds covers the explicit edge case contracts: zero
// page size, empty data, and reading once the cursor is past the tail.
func TestReadPagePageSizeBounds(t *testing.T) {
	db := testOpen(t)
	defer testClose(db)

	opts := PageOptions{}

	// Empty database: first read returns an empty, non-nil page and a cursor
	// that stays empty on repeated reads.
	var page []KV
	var cursor Cursor
	if err := db.View(func(tx *Tx) error {
		var e error
		page, cursor, e = tx.ReadPage(opts, 4, Cursor{})
		return e
	}); err != nil {
		t.Fatal(err)
	}
	if page == nil || len(page) != 0 {
		t.Fatalf("empty db: want empty non-nil page, got %#v", page)
	}
	if cursor.hasLast {
		t.Fatal("empty db: cursor must not record a last item")
	}
	if err := db.View(func(tx *Tx) error {
		page, _, e := tx.ReadPage(opts, 4, cursor)
		if e != nil {
			return e
		}
		if len(page) != 0 {
			t.Fatalf("empty db second read: want empty page, got %v", page)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Update(func(tx *Tx) error {
		for _, k := range []string{"a", "b", "c"} {
			if _, _, err := tx.Set(k, "v", nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Zero page size is rejected and any cursor passed in is untouched.
	if err := db.View(func(tx *Tx) error {
		p, c, e := tx.ReadPage(opts, 0, Cursor{})
		if e != ErrInvalidOperation {
			t.Fatalf("zero page size: want ErrInvalidOperation, got %v", e)
		}
		if p != nil || c != (Cursor{}) {
			t.Fatal("zero page size must not return items or advance a cursor")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Negative page size is rejected as well.
	if err := db.View(func(tx *Tx) error {
		if _, _, e := tx.ReadPage(opts, -1, Cursor{}); e != ErrInvalidOperation {
			t.Fatalf("negative page size: want ErrInvalidOperation, got %v", e)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Walk to the tail, then confirm further reads stay empty and return the
	// same cursor instead of rewinding.
	got, end := pageAll(t, db, opts, 2, Cursor{})
	want := []KV{{"a", "v"}, {"b", "v"}, {"c", "v"}}
	assertKVEqual(t, want, got, "tail walk")

	if err := db.View(func(tx *Tx) error {
		p, c, e := tx.ReadPage(opts, 2, end)
		if e != nil {
			return e
		}
		if len(p) != 0 {
			t.Fatalf("past tail: want empty page, got %v", p)
		}
		if c != end {
			t.Fatal("past tail: cursor must remain at the tail position")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestReadPageMutations is acceptance gate #2: inserts and deletes of keys
// earlier than the cursor must not replay read items or skip unread ones.
func TestReadPageMutations(t *testing.T) {
	db := testOpen(t)
	defer testClose(db)

	opts := PageOptions{}
	if err := db.Update(func(tx *Tx) error {
		for i := 0; i < 10; i++ {
			k := string(rune('a' + i))
			if _, _, err := tx.Set(k, "1", nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Read the first page of three items.
	var cursor Cursor
	if err := db.View(func(tx *Tx) error {
		page, c, e := tx.ReadPage(opts, 3, Cursor{})
		if e != nil {
			return e
		}
		assertKVEqual(t,
			[]KV{{"a", "1"}, {"b", "1"}, {"c", "1"}}, page, "first page")
		cursor = c
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Mutate only keys that sort before the cursor position.
	if err := db.Update(func(tx *Tx) error {
		if _, err := tx.Delete("a"); err != nil {
			return err
		}
		if _, err := tx.Delete("b"); err != nil {
			return err
		}
		// Insert a brand new key before the cursor.
		if _, _, err := tx.Set("a0", "1", nil); err != nil {
			return err
		}
		// Insert a key between already read and unread regions.
		if _, _, err := tx.Set("c5", "1", nil); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Resume: the new "a0" must not be replayed, deleted keys must not gap the
	// unread region, and "c5" is unread so it is delivered.
	got, _ := pageAll(t, db, opts, 3, cursor)
	want := []KV{
		{"c5", "1"}, {"d", "1"}, {"e", "1"}, {"f", "1"},
		{"g", "1"}, {"h", "1"}, {"i", "1"}, {"j", "1"},
	}
	assertKVEqual(t, want, got, "resume after early inserts/deletes")
}

// TestReadPageMutationsDescend repeats the mutation lifecycle while walking a
// descending range, where the already read region sorts after the anchor. An
// inserted key in that region must not replay and deletes there must not gap
// the unread prefix.
func TestReadPageMutationsDescend(t *testing.T) {
	db := testOpen(t)
	defer testClose(db)

	opts := PageOptions{Descend: true}
	if err := db.Update(func(tx *Tx) error {
		for i := 0; i < 10; i++ {
			k := string(rune('a' + i))
			if _, _, err := tx.Set(k, "1", nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Descending first page is the three largest keys.
	var cursor Cursor
	if err := db.View(func(tx *Tx) error {
		page, c, e := tx.ReadPage(opts, 3, Cursor{})
		if e != nil {
			return e
		}
		assertKVEqual(t,
			[]KV{{"j", "1"}, {"i", "1"}, {"h", "1"}}, page, "descending first page")
		cursor = c
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Delete two read keys and insert one key above the anchor (read region)
	// and one key in the unread region.
	if err := db.Update(func(tx *Tx) error {
		if _, err := tx.Delete("j"); err != nil {
			return err
		}
		if _, err := tx.Delete("i"); err != nil {
			return err
		}
		if _, _, err := tx.Set("z1", "1", nil); err != nil {
			return err
		}
		if _, _, err := tx.Set("g5", "1", nil); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	got, _ := pageAll(t, db, opts, 3, cursor)
	want := []KV{
		{"g5", "1"}, {"g", "1"}, {"f", "1"}, {"e", "1"},
		{"d", "1"}, {"c", "1"}, {"b", "1"}, {"a", "1"},
	}
	assertKVEqual(t, want, got, "descending resume after inserts/deletes")

	// A fresh scan from a zero cursor sees the inserted key and skips the
	// deleted ones, proving the resumed cursor did not silently change the set.
	fresh, _ := pageAll(t, db, opts, 3, Cursor{})
	var expectFresh []KV
	if err := db.View(func(tx *Tx) error {
		expectFresh = collectRange(tx, opts)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	assertKVEqual(t, expectFresh, fresh, "descending fresh scan after mutations")
}

// TestReadPageAnchorDeletion covers the strongest continuity case: the exact
// item the cursor points at is removed before the next read. The seek anchor
// disappears, so the walk starts at the first item after it and must neither
// repeat nor skip. It is exercised on both the key tree and an index tree
// with duplicate values.
func TestReadPageAnchorDeletion(t *testing.T) {
	for _, useIndex := range []bool{false, true} {
		name := "key tree"
		opts := PageOptions{}
		if useIndex {
			name = "index tree"
			opts = PageOptions{Index: "ages"}
		}
		t.Run(name, func(t *testing.T) {
			db := testOpen(t)
			defer testClose(db)
			if err := db.Update(func(tx *Tx) error {
				if useIndex {
					if err := tx.CreateIndex("ages", "*", IndexInt); err != nil {
						return err
					}
				}
				for i := 0; i < 8; i++ {
					k := "k" + string(rune('0'+i))
					v := string(rune('0' + i%3)) // duplicate index values
					if _, _, err := tx.Set(k, v, nil); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}

			// Capture the stable list and the first page/anchor.
			var full []KV
			var cursor Cursor
			if err := db.View(func(tx *Tx) error {
				full = collectRange(tx, opts)
				page, c, e := tx.ReadPage(opts, 3, Cursor{})
				if e != nil {
					return e
				}
				if len(page) != 3 {
					t.Fatalf("want 3 items, got %d", len(page))
				}
				cursor = c
				return nil
			}); err != nil {
				t.Fatal(err)
			}

			// Delete the precise anchor item.
			if err := db.Update(func(tx *Tx) error {
				if _, err := tx.Delete(cursor.lastKey); err != nil {
					return err
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}

			got, _ := pageAll(t, db, opts, 3, cursor)

			// Expected continuation is the stable tail after the first three
			// delivered items, with the deleted anchor removed if it falls in
			// that tail. The anchor is the third item here, so it is normally
			// already excluded by the slice and this also stays correct on an
			// index ordering where it may land elsewhere.
			var want []KV
			for _, kv := range full[3:] {
				if kv.Key == cursor.lastKey {
					continue
				}
				want = append(want, kv)
			}
			assertKVEqual(t, want, got, "resume after anchor deletion")

			// No key appears twice across the delivered and continued pages.
			seen := map[string]bool{}
			for _, kv := range got {
				if seen[kv.Key] {
					t.Fatalf("key %q replayed after anchor deletion", kv.Key)
				}
				seen[kv.Key] = true
			}
		})
	}
}

// TestReadPageMutationsIndex repeats the mutation lifecycle on an index tree
// with duplicate values, where ordering is (value, key).
func TestReadPageMutationsIndex(t *testing.T) {
	db := testOpen(t)
	defer testClose(db)

	if err := db.Update(func(tx *Tx) error {
		return tx.CreateIndex("ages", "*", IndexInt)
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		for i := 0; i < 12; i++ {
			k := "k" + string(rune('0'+i%10)) + string(rune('0'+i/10))
			v := string(rune('0' + (i % 4))) // values 0..3, heavily duplicated
			if _, _, err := tx.Set(k, v, nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	opts := PageOptions{Index: "ages"}
	var cursor Cursor
	if err := db.View(func(tx *Tx) error {
		page, c, e := tx.ReadPage(opts, 4, Cursor{})
		if e != nil {
			return e
		}
		if len(page) != 4 {
			t.Fatalf("want 4 items, got %d", len(page))
		}
		cursor = c
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Insert lower-valued and same-valued items, all of which sort at or
	// before the cursor region.
	if err := db.Update(func(tx *Tx) error {
		if _, _, err := tx.Set("early0", "0", nil); err != nil {
			return err
		}
		if _, _, err := tx.Set("mid0", "0", nil); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// The anchor of the saved cursor is the fourth item, k10. The two inserts
	// sort before it (mid0 immediately so), so neither may replay; the
	// continuation is the fixed tail of items strictly after the anchor under
	// the (value, key) order.
	got, _ := pageAll(t, db, opts, 4, cursor)
	want := []KV{
		{"k50", "1"}, {"k90", "1"},
		{"k01", "2"}, {"k20", "2"}, {"k60", "2"},
		{"k11", "3"}, {"k30", "3"}, {"k70", "3"},
	}
	assertKVEqual(t, want, got, "index resume after inserts")

	// New reads from a zero cursor still see every item (including the anchor
	// and both inserts), while the resumed cursor never grows backwards to
	// include the pre-anchor inserts.
	fresh, _ := pageAll(t, db, opts, 4, Cursor{})
	var expectFresh []KV
	if err := db.View(func(tx *Tx) error {
		expectFresh = collectRange(tx, opts)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	assertKVEqual(t, expectFresh, fresh, "fresh scan sees the inserts")
}

// TestReadPageExpiration ensures expiring items are skipped just like the
// ordinary range scans and never break cursor continuity.
func TestReadPageExpiration(t *testing.T) {
	db := testOpen(t)
	defer testClose(db)

	opts := PageOptions{}
	now := time.Now()
	if err := db.Update(func(tx *Tx) error {
		// "b" and "d" expire almost immediately.
		if _, _, err := tx.Set("a", "1", nil); err != nil {
			return err
		}
		if _, _, err := tx.Set("b", "1", &SetOptions{
			Expires: true, TTL: 40 * time.Millisecond,
		}); err != nil {
			return err
		}
		if _, _, err := tx.Set("c", "1", nil); err != nil {
			return err
		}
		if _, _, err := tx.Set("d", "1", &SetOptions{
			Expires: true, TTL: 40 * time.Millisecond,
		}); err != nil {
			return err
		}
		if _, _, err := tx.Set("e", "1", nil); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_ = now

	// First page is read while everything is alive.
	var cursor Cursor
	if err := db.View(func(tx *Tx) error {
		page, c, e := tx.ReadPage(opts, 2, Cursor{})
		if e != nil {
			return e
		}
		assertKVEqual(t, []KV{{"a", "1"}, {"b", "1"}}, page, "page while alive")
		cursor = c
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Wait for "b" and "d" to expire, then resume. The expired items are
	// skipped exactly as a single range scan would skip them, and the cursor
	// continues without replaying "a".
	time.Sleep(80 * time.Millisecond)
	got, _ := pageAll(t, db, opts, 2, cursor)
	assertKVEqual(t, []KV{{"c", "1"}, {"e", "1"}}, got, "resume after expiry")

	// The merged result equals what a single range query returns now.
	if err := db.View(func(tx *Tx) error {
		want := collectRange(tx, opts)
		assertKVEqual(t, want,
			append([]KV{{"a", "1"}}, got...), "merged vs range after expiry")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestReadPageCancelRestart models a client that stops processing mid-stream:
// it restarts from the last complete cursor and never replays delivered items.
func TestReadPageCancelRestart(t *testing.T) {
	db := testOpen(t)
	defer testClose(db)

	opts := PageOptions{Descend: true}
	if err := db.Update(func(tx *Tx) error {
		for i := 0; i < 9; i++ {
			k := string(rune('a' + i))
			if _, _, err := tx.Set(k, "v", nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Simulate two delivered pages followed by a cancel.
	var cursor Cursor
	var delivered []KV
	for p := 0; p < 2; p++ {
		if err := db.View(func(tx *Tx) error {
			page, c, e := tx.ReadPage(opts, 3, cursor)
			if e != nil {
				return e
			}
			delivered = append(delivered, page...)
			cursor = c
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	lastComplete := cursor

	// Restart from the saved complete cursor, in fresh transactions, and
	// confirm the union has no duplicate and matches the full range scan.
	rest, _ := pageAll(t, db, opts, 3, lastComplete)
	merged := append(append([]KV{}, delivered...), rest...)

	seen := map[string]bool{}
	for _, kv := range merged {
		if seen[kv.Key] {
			t.Fatalf("key %q was replayed after restart", kv.Key)
		}
		seen[kv.Key] = true
	}
	var want []KV
	if err := db.View(func(tx *Tx) error {
		want = collectRange(tx, opts)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	assertKVEqual(t, want, merged, "cancel/restart merged sequence")
}

// TestReadPageSerialization proves the cursor is portable across processes
// (simulated by marshaling, dropping the in-memory cursor, unmarshaling) and
// that the data container being a different instance does not alter paging.
func TestReadPageSerialization(t *testing.T) {
	path := "cursor_serial.db"
	defer os.RemoveAll(path)
	_ = os.RemoveAll(path)

	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	opts := PageOptions{}
	if err := db.Update(func(tx *Tx) error {
		for i := 0; i < 10; i++ {
			k := string(rune('a' + i))
			if _, _, err := tx.Set(k, k, nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var cursor Cursor
	if err := db.View(func(tx *Tx) error {
		page, c, e := tx.ReadPage(opts, 4, Cursor{})
		if e != nil {
			return e
		}
		if len(page) != 4 {
			t.Fatalf("want 4 items, got %d", len(page))
		}
		cursor = c
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Serialize, then reopen the database: the unmarshaled cursor resumes in a
	// brand new container instance backed by the same persisted file.
	blob, err := cursor.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if len(blob) == 0 {
		t.Fatal("empty serialized cursor")
	}
	var restored Cursor
	if err := restored.UnmarshalBinary(blob); err != nil {
		t.Fatal(err)
	}
	if restored != cursor {
		t.Fatalf("round trip mismatch: want %+v, got %+v", cursor, restored)
	}

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer testClosePath(db2, path)
	got, _ := pageAll(t, db2, opts, 4, restored)
	want := []KV{
		{"e", "e"}, {"f", "f"}, {"g", "g"}, {"h", "h"},
		{"i", "i"}, {"j", "j"},
	}
	assertKVEqual(t, want, got, "cross-process resume")

	// The zero cursor must also round trip and start a fresh range read.
	zeroBlob, err := Cursor{}.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	var zero Cursor
	if err := zero.UnmarshalBinary(zeroBlob); err != nil {
		t.Fatal(err)
	}
	full, _ := pageAll(t, db2, opts, 3, zero)
	var expect []KV
	if err := db2.View(func(tx *Tx) error {
		expect = collectRange(tx, opts)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	assertKVEqual(t, expect, full, "zero cursor round trip")

	// Corrupt payloads are rejected rather than interpreted.
	for _, bad := range [][]byte{nil, {}, {0}, {cursorBinaryVersion},
		{cursorBinaryVersion, 0, 0xff}, blob[:len(blob)-1]} {
		var c Cursor
		if err := c.UnmarshalBinary(bad); err == nil {
			t.Fatalf("expected error unmarshaling %v", bad)
		}
	}
}

// TestReadPageSerializationIndex repeats the cross process check on an index
// tree with duplicate values, where ordering is (value, key). The index is
// rebuilt after reopening, proving paging is unaffected by the key/value
// container instance as long as the named index keeps the same ordering.
func TestReadPageSerializationIndex(t *testing.T) {
	path := "cursor_serial_index.db"
	defer os.RemoveAll(path)
	_ = os.RemoveAll(path)

	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	opts := PageOptions{Index: "ages"}
	if err := db.Update(func(tx *Tx) error {
		if err := tx.CreateIndex("ages", "*", IndexInt); err != nil {
			return err
		}
		for i := 0; i < 10; i++ {
			k := "k" + string(rune('0'+i))
			if _, _, err := tx.Set(k, string(rune('0'+i%3)), nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var cursor Cursor
	var firstPage []KV
	if err := db.View(func(tx *Tx) error {
		page, c, e := tx.ReadPage(opts, 3, Cursor{})
		if e != nil {
			return e
		}
		firstPage = page
		cursor = c
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	blob, err := cursor.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	var restored Cursor
	if err := restored.UnmarshalBinary(blob); err != nil {
		t.Fatal(err)
	}
	if restored != cursor {
		t.Fatalf("round trip mismatch: want %+v, got %+v", cursor, restored)
	}

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer testClosePath(db2, path)
	// Rebuild the named index; it must use the same less function.
	if err := db2.CreateIndex("ages", "*", IndexInt); err != nil {
		t.Fatal(err)
	}

	rest, _ := pageAll(t, db2, opts, 3, restored)
	merged := append(append([]KV{}, firstPage...), rest...)
	var expect []KV
	if err := db2.View(func(tx *Tx) error {
		expect = collectRange(tx, opts)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	assertKVEqual(t, expect, merged, "index cross process merged sequence")
}

// TestReadPageCursorValidation ensures a cursor can never be replayed against
// a different range definition and cannot move backwards.
func TestReadPageCursorValidation(t *testing.T) {
	db := testOpen(t)
	defer testClose(db)

	if err := db.Update(func(tx *Tx) error {
		if err := tx.CreateIndex("ages", "*", IndexInt); err != nil {
			return err
		}
		for i := 0; i < 6; i++ {
			k := string(rune('a' + i))
			if _, _, err := tx.Set(k, string(rune('0'+i)), nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	base := PageOptions{GreaterOrEqual: "b", LessThan: "e"}
	var cursor Cursor
	if err := db.View(func(tx *Tx) error {
		page, c, e := tx.ReadPage(base, 2, Cursor{})
		if e != nil {
			return e
		}
		if len(page) != 2 {
			t.Fatalf("want 2 items, got %d", len(page))
		}
		cursor = c
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	invalid := []PageOptions{
		{GreaterOrEqual: "a", LessThan: "e"},                // different lower bound
		{GreaterOrEqual: "b", LessThan: "f"},                // different upper bound
		{GreaterOrEqual: "b", LessThan: "e", Descend: true}, // direction
		{Index: "ages", GreaterOrEqual: "b", LessThan: "e"}, // tree
	}
	for _, opts := range invalid {
		if err := db.View(func(tx *Tx) error {
			if _, _, e := tx.ReadPage(opts, 2, cursor); e != ErrInvalidOperation {
				t.Fatalf("opts %+v: want ErrInvalidOperation, got %v", opts, e)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Unknown index surfaces the same error as the existing scans.
	if err := db.View(func(tx *Tx) error {
		if _, _, e := tx.ReadPage(PageOptions{Index: "nope"}, 2, Cursor{}); e != ErrNotFound {
			t.Fatalf("want ErrNotFound, got %v", e)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// A closed transaction is rejected.
	tx, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx.ReadPage(base, 2, Cursor{}); err != ErrTxClosed {
		t.Fatalf("want ErrTxClosed, got %v", err)
	}
}

// TestReadPageDoesNotChangeRangeScans is the compatibility half of gate #1:
// the new entry point is purely additive and the ordinary full traversal and
// range entry points keep their exact behavior and ordering.
func TestReadPageDoesNotChangeRangeScans(t *testing.T) {
	db := testOpen(t)
	defer testClose(db)

	if err := db.Update(func(tx *Tx) error {
		if err := tx.CreateIndex("ages", "*", IndexInt); err != nil {
			return err
		}
		set := []struct{ k, v string }{
			{"k1", "3"}, {"k2", "1"}, {"k3", "2"},
			{"k4", "1"}, {"k5", "2"}, {"k6", "10"},
		}
		for _, kv := range set {
			if _, _, err := tx.Set(kv.k, kv.v, nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	wantKeys := []string{"k1", "k2", "k3", "k4", "k5", "k6"}
	if err := db.View(func(tx *Tx) error {
		var keys []string
		if err := tx.Ascend("", func(key, _ string) bool {
			keys = append(keys, key)
			return true
		}); err != nil {
			return err
		}
		if len(keys) != len(wantKeys) {
			t.Fatalf("Ascend changed: want %v, got %v", wantKeys, keys)
		}
		for i := range keys {
			if keys[i] != wantKeys[i] {
				t.Fatalf("Ascend order changed at %d: want %s, got %s",
					i, wantKeys[i], keys[i])
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Running pagination must not alter subsequent range scans.
	pageAll(t, db, PageOptions{Index: "ages"}, 2, Cursor{})
	if err := db.View(func(tx *Tx) error {
		var keys []string
		if err := tx.Ascend("", func(key, _ string) bool {
			keys = append(keys, key)
			return true
		}); err != nil {
			return err
		}
		if len(keys) != len(wantKeys) {
			t.Fatalf("Ascend changed after paging: want %v, got %v", wantKeys, keys)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
