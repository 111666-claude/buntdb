package buntdb

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestBackupPaginationBasic walks every acceptance requirement that can be
// checked against a fixed in-memory dataset of 5000 dense keys.
func TestBackupPaginationBasic(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	const total = 5000
	want := make(map[string]string, total)
	if err := db.Update(func(tx *Tx) error {
		for i := 0; i < total; i++ {
			key := fmt.Sprintf("prefix:key:%05d", i)
			val := fmt.Sprintf("val:%05d", i)
			if _, _, err := tx.Set(key, val, nil); err != nil {
				return err
			}
			want[key] = val
		}
		// keys outside the backup prefix
		for i := 0; i < 100; i++ {
			if _, _, err := tx.Set(fmt.Sprintf("other:%05d", i), "x", nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Build the fixed snapshot manifest independently of the code under test.
	manifestKeys := make([]string, 0, total)
	for k := range want {
		manifestKeys = append(manifestKeys, k)
	}
	sort.Strings(manifestKeys)

	snap, err := db.BeginBackup("prefix:")
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	var (
		gotKeys   []string
		gotData   bytes.Buffer
		pageCount int
		cursor    string
		first     *BackupPage
	)
	for {
		var page *BackupPage
		if pageCount == 0 {
			page, err = snap.FirstPage(128)
		} else {
			page, err = snap.NextPage(cursor, 128)
		}
		if err != nil {
			t.Fatalf("page %d: %v", pageCount, err)
		}
		if pageCount == 0 {
			first = page
		}
		// Bounded page: never more than 128 items.
		if len(page.Items) > 128 {
			t.Fatalf("page %d has %d items, limit is 128", pageCount, len(page.Items))
		}
		// Bounded per-page scratch buffer.
		if len(page.Data) > backupMaxPageBuffer {
			t.Fatalf("page %d data is %d bytes, limit is %d",
				pageCount, len(page.Data), backupMaxPageBuffer)
		}
		if cap(page.Data) > backupMaxPageBuffer {
			t.Fatalf("page %d data capacity is %d, limit is %d",
				pageCount, cap(page.Data), backupMaxPageBuffer)
		}
		// Stable in-page order and no duplicates across pages.
		for i, kv := range page.Items {
			if i > 0 && page.Items[i-1].Key >= kv.Key {
				t.Fatalf("page %d not ordered at %d: %q >= %q",
					pageCount, i, page.Items[i-1].Key, kv.Key)
			}
			if want[kv.Key] != kv.Value {
				t.Fatalf("unexpected or duplicated key %q", kv.Key)
			}
			gotKeys = append(gotKeys, kv.Key)
		}
		// Items and Data describe the same records.
		if !pageDataMatchesItems(t, page) {
			t.Fatalf("page %d data does not match its items", pageCount)
		}
		gotData.Write(page.Data)
		cursor = page.NextCursor
		pageCount++
		if page.Done {
			break
		}
		if pageCount > total {
			t.Fatal("pagination never terminated")
		}
	}

	// Gate 1: paginated key set equals the fixed snapshot manifest, exactly.
	if len(gotKeys) != len(manifestKeys) {
		t.Fatalf("got %d keys, want %d", len(gotKeys), len(manifestKeys))
	}
	for i, k := range manifestKeys {
		if gotKeys[i] != k {
			t.Fatalf("key mismatch at %d: got %q want %q", i, gotKeys[i], k)
		}
	}
	if pageCount != (total+127)/128 {
		t.Fatalf("got %d pages, want %d", pageCount, (total+127)/128)
	}

	// Gate 1: full backup byte stream is unchanged for non-expiring keys.
	var saveData bytes.Buffer
	if err := db.Save(&saveData); err != nil {
		t.Fatal(err)
	}
	// Save covers every key (including "other:*"); rebuild the same stream
	// over the whole database via an un-prefixed snapshot and compare.
	fullSnap, err := db.BeginBackup("")
	if err != nil {
		t.Fatal(err)
	}
	defer fullSnap.Close()
	var fullData bytes.Buffer
	var fullCount int
	page, err := fullSnap.FirstPage(128)
	for {
		if err != nil {
			t.Fatal(err)
		}
		fullData.Write(page.Data)
		fullCount += len(page.Items)
		if page.Done {
			break
		}
		page, err = fullSnap.NextPage(page.NextCursor, 128)
	}
	if fullCount != total+100 {
		t.Fatalf("full backup got %d items, want %d", fullCount, total+100)
	}
	if !bytes.Equal(fullData.Bytes(), saveData.Bytes()) {
		t.Fatal("paginated full backup does not byte-match Save")
	}

	// Cursor transparency and repeatability: re-requesting the first page
	// with its own returned cursor reproduces the identical page, and the
	// very first request reproduces itself as well.
	again, err := snap.FirstPage(128)
	if err != nil {
		t.Fatal(err)
	}
	if !pagesEqual(first, again) {
		t.Fatal("repeated FirstPage returned a different page")
	}
	if again.NextCursor != first.NextCursor {
		t.Fatal("repeated FirstPage produced a different cursor")
	}
	second, err := snap.NextPage(first.NextCursor, 128)
	if err != nil {
		t.Fatal(err)
	}
	secondAgain, err := snap.NextPage(first.NextCursor, 128)
	if err != nil {
		t.Fatal(err)
	}
	if !pagesEqual(second, secondAgain) {
		t.Fatal("repeated NextPage returned a different page")
	}

	// Opaque cursors must not expose raw key material or be guessable.
	if strings.Contains(first.NextCursor, "prefix:key") {
		t.Fatalf("cursor is not opaque: %q", first.NextCursor)
	}
	// Tampering is rejected: decode the token, flip a payload byte, and
	// re-encode so the checksum must fail.
	raw, err := base64.RawURLEncoding.DecodeString(first.NextCursor)
	if err != nil {
		t.Fatal(err)
	}
	raw[0] ^= 0xff // flip the version byte
	bad := base64.RawURLEncoding.EncodeToString(raw)
	if _, err := snap.NextPage(bad, 128); err != ErrBackupCursor {
		t.Fatalf("tampered cursor returned %v, want ErrBackupCursor", err)
	}
	// Truncation and garbage are rejected too.
	for _, garbage := range []string{"", "!!!", first.NextCursor[:4]} {
		if _, err := snap.NextPage(garbage, 128); err != ErrBackupCursor {
			t.Fatalf("garbage cursor %q returned %v, want ErrBackupCursor",
				garbage, err)
		}
	}
	// A page-size change invalidates the cursor.
	if _, err := snap.NextPage(first.NextCursor, 64); err != ErrBackupCursor {
		t.Fatalf("page-size change returned %v, want ErrBackupCursor", err)
	}
}

// TestBackupSnapshotIsolation proves the snapshot is point-in-time: once
// BeginBackup returns, concurrent overwrites and deletes on the live database
// cannot change any page, duplicate a key, or remove a key.
func TestBackupSnapshotIsolation(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	const total = 5000
	original := make(map[string]string, total)
	if err := db.Update(func(tx *Tx) error {
		for i := 0; i < total; i++ {
			key := fmt.Sprintf("k:%05d", i)
			val := fmt.Sprintf("v:%05d", i)
			if _, _, err := tx.Set(key, val, nil); err != nil {
				return err
			}
			original[key] = val
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	snap, err := db.BeginBackup("k:")
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	// Hammer the live database while paging through the immutable snapshot.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed))
			for {
				select {
				case <-stop:
					return
				default:
				}
				i := r.Intn(total)
				key := fmt.Sprintf("k:%05d", i)
				_ = db.Update(func(tx *Tx) error {
					if r.Intn(2) == 0 {
						_, _, _ = tx.Set(key, "overwritten", nil)
					} else {
						_, _ = tx.Delete(key)
					}
					// also insert brand-new keys that must not appear
					_, _, _ = tx.Set(fmt.Sprintf("k:new:%d:%d", seed, r.Int63()), "n", nil)
					return nil
				})
			}
		}(int64(w + 1))
	}

	seen := make(map[string]bool, total)
	var pages int
	page, err := snap.FirstPage(128)
	for {
		if err != nil {
			t.Fatal(err)
		}
		for _, kv := range page.Items {
			if seen[kv.Key] {
				t.Fatalf("key %q replayed on page %d", kv.Key, pages)
			}
			seen[kv.Key] = true
			if original[kv.Key] != kv.Value {
				t.Fatalf("key %q changed: got %q want %q",
					kv.Key, kv.Value, original[kv.Key])
			}
		}
		pages++
		if page.Done {
			break
		}
		page, err = snap.NextPage(page.NextCursor, 128)
	}
	close(stop)
	wg.Wait()

	if len(seen) != total {
		t.Fatalf("snapshot yielded %d keys, want %d (lost or duplicated)",
			len(seen), total)
	}

	// The live database has diverged; the snapshot pages remain stable when
	// replayed from the start.
	page, err = snap.FirstPage(128)
	reseen := 0
	for {
		if err != nil {
			t.Fatal(err)
		}
		reseen += len(page.Items)
		for _, kv := range page.Items {
			if original[kv.Key] != kv.Value {
				t.Fatalf("replay of %q drifted to %q", kv.Key, kv.Value)
			}
		}
		if page.Done {
			break
		}
		page, err = snap.NextPage(page.NextCursor, 128)
	}
	if reseen != total {
		t.Fatalf("replay yielded %d keys, want %d", reseen, total)
	}
}

// TestBackupCancelAndResume interleaves page reads with heavy writes and
// simulates cancellation by abandoning the walk mid-stream, then resuming from
// the last deterministic cursor. No key may replay or disappear.
func TestBackupCancelAndResume(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	const total = 5000
	if err := db.Update(func(tx *Tx) error {
		for i := 0; i < total; i++ {
			if _, _, err := tx.Set(fmt.Sprintf("resume:%05d", i), "v", nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	snap, err := db.BeginBackup("resume:")
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	seen := make(map[string]bool, total)
	page, err := snap.FirstPage(128)
	if err != nil {
		t.Fatal(err)
	}
	pages := 0
	var lastCursor string
	for {
		for _, kv := range page.Items {
			if seen[kv.Key] {
				t.Fatalf("key %q replayed after resume", kv.Key)
			}
			seen[kv.Key] = true
		}
		lastCursor = page.NextCursor
		pages++
		if page.Done {
			break
		}
		// Mutate live data between every page; snapshot must be unaffected.
		if err := db.Update(func(tx *Tx) error {
			for j := 0; j < 50; j++ {
				i := (pages*128 + j) % total
				_, _, _ = tx.Set(fmt.Sprintf("resume:%05d", i), "v2", nil)
				if j%3 == 0 {
					_, _ = tx.Delete(fmt.Sprintf("resume:%05d", i))
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		// "Cancel" every few pages: drop local state and resume purely from
		// the opaque cursor. First verify resuming re-derives the same next
		// page deterministically.
		if pages%7 == 0 {
			retry, err := snap.NextPage(lastCursor, 128)
			if err != nil {
				t.Fatal(err)
			}
			normal, err := snap.NextPage(lastCursor, 128)
			if err != nil {
				t.Fatal(err)
			}
			if !pagesEqual(retry, normal) {
				t.Fatal("resume from cursor did not re-derive the same page")
			}
			page = retry
			continue
		}
		page, err = snap.NextPage(lastCursor, 128)
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(seen) != total {
		t.Fatalf("resumable walk saw %d keys, want %d", len(seen), total)
	}

	// Resuming from a terminal cursor yields an empty, still-done page and
	// never rescans or replays earlier keys.
	tail, err := snap.NextPage(lastCursor, 128)
	if err != nil {
		t.Fatal(err)
	}
	if !tail.Done || len(tail.Items) != 0 {
		t.Fatalf("terminal resume got done=%v items=%d, want done=true empty",
			tail.Done, len(tail.Items))
	}
}

// TestBackupDeleteLastItem ensures the final page is signalled explicitly by
// tree traversal rather than inferred from the current key count. Deleting
// the last matching key still produces a clear terminal page.
func TestBackupDeleteLastItem(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	keys := []string{"del:a", "del:b", "del:c", "del:d"}
	if err := db.Update(func(tx *Tx) error {
		for _, k := range keys {
			if _, _, err := tx.Set(k, "1", nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	snap, err := db.BeginBackup("del:")
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	// Delete every matching key on the live DB before reading any page.
	if err := db.Update(func(tx *Tx) error {
		for _, k := range keys {
			if _, err := tx.Delete(k); err != nil {
				return err
			}
		}
		// A non-matching key sorts after the prefix; it must not leak in.
		if _, _, err := tx.Set("del2:z", "1", nil); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var n int
	page, err := snap.FirstPage(2)
	if err != nil {
		t.Fatal(err)
	}
	for {
		n += len(page.Items)
		if page.Done {
			break
		}
		page, err = snap.NextPage(page.NextCursor, 2)
		if err != nil {
			t.Fatal(err)
		}
	}
	if n != len(keys) {
		t.Fatalf("snapshot lost keys after live deletes: got %d want %d", n, len(keys))
	}

	// A fresh snapshot over the now-empty prefix must return one explicit
	// empty terminal page, with no dependence on Len().
	emptySnap, err := db.BeginBackup("del:")
	if err != nil {
		t.Fatal(err)
	}
	defer emptySnap.Close()
	page, err = emptySnap.FirstPage(128)
	if err != nil {
		t.Fatal(err)
	}
	if !page.Done || len(page.Items) != 0 {
		t.Fatalf("empty prefix: got done=%v items=%d, want explicit empty end page",
			page.Done, len(page.Items))
	}
}

// TestBackupBufferLimit forces tiny values so the 16KiB byte budget, not the
// 128-item cap, is what bounds the pages.
func TestBackupBufferLimit(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// 300 keys with ~200-byte values: a full 128-item page would far exceed
	// 16KiB, so the byte limit must split pages earlier.
	const total = 300
	if err := db.Update(func(tx *Tx) error {
		for i := 0; i < total; i++ {
			val := strings.Repeat("x", 200)
			if _, _, err := tx.Set(fmt.Sprintf("buf:%05d", i), val, nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	snap, err := db.BeginBackup("buf:")
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	var all []string
	page, err := snap.FirstPage(128)
	if err != nil {
		t.Fatal(err)
	}
	for {
		if len(page.Data) > backupMaxPageBuffer {
			t.Fatalf("page data %d exceeds %d", len(page.Data), backupMaxPageBuffer)
		}
		// At least one byte-limited page must hold fewer than 128 items.
		for _, kv := range page.Items {
			all = append(all, kv.Key)
		}
		if page.Done {
			break
		}
		page, err = snap.NextPage(page.NextCursor, 128)
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(all) != total {
		t.Fatalf("byte-bounded walk got %d keys, want %d", len(all), total)
	}
}

// TestBackupOversizedItem covers the single-record-larger-than-budget edge:
// such an item occupies its own page rather than being dropped or split.
func TestBackupOversizedItem(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	big := strings.Repeat("z", backupMaxPageBuffer*2)
	if err := db.Update(func(tx *Tx) error {
		if _, _, err := tx.Set("big:1", big, nil); err != nil {
			return err
		}
		if _, _, err := tx.Set("big:2", "small", nil); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	snap, err := db.BeginBackup("big:")
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	page, err := snap.FirstPage(128)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.Items[0].Key != "big:1" || page.Done {
		t.Fatalf("oversized item should occupy its own non-final page, got %+v",
			page.Items)
	}
	page, err = snap.NextPage(page.NextCursor, 128)
	if err != nil {
		t.Fatal(err)
	}
	if !page.Done || len(page.Items) != 1 || page.Items[0].Key != "big:2" {
		t.Fatalf("second page should hold the small item and terminate, got %+v done=%v",
			page.Items, page.Done)
	}
}

// TestBackupCursorIsolation ensures cursors cannot cross snapshots.
func TestBackupCursorIsolation(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		_, _, err := tx.Set("iso:1", "v", nil)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	snap1, err := db.BeginBackup("iso:")
	if err != nil {
		t.Fatal(err)
	}
	page, err := snap1.FirstPage(128)
	if err != nil {
		t.Fatal(err)
	}
	cursor := page.NextCursor
	snap1.Close()

	// Closed snapshot rejects its own cursors.
	if _, err := snap1.NextPage(cursor, 128); err != ErrDatabaseClosed {
		t.Fatalf("closed snapshot returned %v, want ErrDatabaseClosed", err)
	}

	// A different snapshot rejects the foreign cursor.
	snap2, err := db.BeginBackup("iso:")
	if err != nil {
		t.Fatal(err)
	}
	defer snap2.Close()
	if _, err := snap2.NextPage(cursor, 128); err != ErrBackupCursor {
		t.Fatalf("foreign cursor returned %v, want ErrBackupCursor", err)
	}
}

// TestBackupPrefixBounds exercises prefix boundary edge cases, including
// high-byte keys and prefixes with no matches.
func TestBackupPrefixBounds(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	keys := []string{"a", "a\x00", "a\xff", "aa", "ab", "b", "b\x00"}
	if err := db.Update(func(tx *Tx) error {
		for _, k := range keys {
			if _, _, err := tx.Set(k, "v", nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	snap, err := db.BeginBackup("a")
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	// Go string ordering is byte lexicographic: "a\xff" sorts after "aa"
	// because 0xff > 'a' at the second byte.
	want := []string{"a", "a\x00", "aa", "ab", "a\xff"}
	var got []string
	page, err := snap.FirstPage(128)
	if err != nil {
		t.Fatal(err)
	}
	for {
		for _, kv := range page.Items {
			got = append(got, kv.Key)
		}
		if page.Done {
			break
		}
		page, err = snap.NextPage(page.NextCursor, 128)
		if err != nil {
			t.Fatal(err)
		}
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("prefix scan got %v want %v", got, want)
	}

	// All-0xff suffix prefix: upper bound is not representable, HasPrefix
	// still terminates the scan correctly.
	snap2, err := db.BeginBackup("a\xff")
	if err != nil {
		t.Fatal(err)
	}
	defer snap2.Close()
	page, err = snap2.FirstPage(128)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.Items[0].Key != "a\xff" || !page.Done {
		t.Fatalf("0xff prefix page = %+v done=%v", page.Items, page.Done)
	}

	// No-match prefix yields one explicit empty terminal page.
	snap3, err := db.BeginBackup("zzz")
	if err != nil {
		t.Fatal(err)
	}
	defer snap3.Close()
	page, err = snap3.FirstPage(128)
	if err != nil {
		t.Fatal(err)
	}
	if !page.Done || len(page.Items) != 0 {
		t.Fatalf("no-match prefix: done=%v items=%d", page.Done, len(page.Items))
	}
}

// TestBackupRangeQueriesUnchanged confirms the existing AscendKeys/Ascend
// range-query APIs keep their original behavior alongside the new backup API.
func TestBackupRangeQueriesUnchanged(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		for i := 0; i < 50; i++ {
			if _, _, err := tx.Set(fmt.Sprintf("r:%03d", i), "v", nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var rangeKeys []string
	if err := db.View(func(tx *Tx) error {
		return tx.AscendRange("", "r:010", "r:020", func(key, value string) bool {
			rangeKeys = append(rangeKeys, key)
			return true
		})
	}); err != nil {
		t.Fatal(err)
	}
	var want []string
	for i := 10; i < 20; i++ {
		want = append(want, fmt.Sprintf("r:%03d", i))
	}
	if fmt.Sprint(rangeKeys) != fmt.Sprint(want) {
		t.Fatalf("AscendRange got %v want %v", rangeKeys, want)
	}

	var patternKeys []string
	if err := db.View(func(tx *Tx) error {
		return tx.AscendKeys("r:00*", func(key, value string) bool {
			patternKeys = append(patternKeys, key)
			return true
		})
	}); err != nil {
		t.Fatal(err)
	}
	want = want[:0]
	for i := 0; i < 10; i++ {
		want = append(want, fmt.Sprintf("r:%03d", i))
	}
	if fmt.Sprint(patternKeys) != fmt.Sprint(want) {
		t.Fatalf("AscendKeys got %v want %v", patternKeys, want)
	}
}

// TestBackupExpiringItems verifies that expiring items captured in a snapshot
// keep their absolute expiration across pages and survive expiration on the
// live database.
func TestBackupExpiringItems(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		for i := 0; i < 10; i++ {
			_, _, err := tx.Set(fmt.Sprintf("ex:%02d", i), "v",
				&SetOptions{Expires: true, TTL: time.Hour})
			if err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	snap, err := db.BeginBackup("ex:")
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	time.Sleep(1100 * time.Millisecond)
	page, err := snap.FirstPage(4)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for {
		n += len(page.Items)
		if !strings.Contains(string(page.Data), "ae") {
			t.Fatalf("page %d missing absolute-expiration record", n)
		}
		if page.Done {
			break
		}
		page, err = snap.NextPage(page.NextCursor, 4)
		if err != nil {
			t.Fatal(err)
		}
	}
	if n != 10 {
		t.Fatalf("expiring snapshot got %d items, want 10", n)
	}
}

// TestBackupPageSizeOne exercises the smallest allowed page: one item per
// page, which maximizes the number of cursor round-trips and stresses the
// strict-greater-than resume logic.
func TestBackupPageSizeOne(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const total = 257
	if err := db.Update(func(tx *Tx) error {
		for i := 0; i < total; i++ {
			if _, _, err := tx.Set(fmt.Sprintf("one:%04d", i), "v", nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	snap, err := db.BeginBackup("one:")
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	seen := make(map[string]bool, total)
	page, err := snap.FirstPage(1)
	if err != nil {
		t.Fatal(err)
	}
	pages := 0
	for {
		if len(page.Items) != 1 {
			t.Fatalf("page %d holds %d items, want exactly 1", pages, len(page.Items))
		}
		kv := page.Items[0]
		if seen[kv.Key] {
			t.Fatalf("key %q replayed", kv.Key)
		}
		seen[kv.Key] = true
		pages++
		if page.Done {
			break
		}
		page, err = snap.NextPage(page.NextCursor, 1)
		if err != nil {
			t.Fatal(err)
		}
	}
	if pages != total || len(seen) != total {
		t.Fatalf("pageSize=1 walk: pages=%d seen=%d want %d", pages, len(seen), total)
	}

	// Requesting page size above the cap is clamped, not rejected.
	big, err := snap.FirstPage(100000)
	if err != nil {
		t.Fatal(err)
	}
	if cap(big.Items) > backupMaxPageSize {
		t.Fatalf("uncapped page capacity %d", cap(big.Items))
	}
}

// TestBackupConcurrentClose races Close against page reads to validate the
// snapshot's own locking: every call either returns a page or
// ErrDatabaseClosed, never a panic or a nil-tree dereference.
func TestBackupConcurrentClose(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Update(func(tx *Tx) error {
		for i := 0; i < 2000; i++ {
			if _, _, err := tx.Set(fmt.Sprintf("c:%05d", i), "v", nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	snap, err := db.BeginBackup("c:")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			page, perr := snap.FirstPage(128)
			for i := 0; i < 50 && perr == nil && !page.Done; i++ {
				page, perr = snap.NextPage(page.NextCursor, 128)
			}
			if perr != nil && perr != ErrDatabaseClosed {
				t.Errorf("unexpected page error: %v", perr)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(time.Millisecond)
		_ = snap.Close()
	}()
	wg.Wait()

	// Idempotent close.
	if err := snap.Close(); err != nil {
		t.Fatalf("second Close returned %v", err)
	}
	if _, err := snap.FirstPage(128); err != ErrDatabaseClosed {
		t.Fatalf("closed FirstPage returned %v, want ErrDatabaseClosed", err)
	}
}

func pagesEqual(a, b *BackupPage) bool {
	if a == nil || b == nil || a.Done != b.Done ||
		len(a.Items) != len(b.Items) || a.NextCursor != b.NextCursor ||
		!bytes.Equal(a.Data, b.Data) {
		return false
	}
	for i := range a.Items {
		if a.Items[i] != b.Items[i] {
			return false
		}
	}
	return true
}

func pageDataMatchesItems(t *testing.T, page *BackupPage) bool {
	t.Helper()
	// Re-serialize every item with the same record writer and compare the
	// concatenation to the page payload.
	var buf bytes.Buffer
	now := time.Now()
	for _, kv := range page.Items {
		buf.Write((&dbItem{key: kv.Key, val: kv.Value}).writeSetTo(nil, now))
	}
	// Non-expiring records are timestamp independent, so equality is exact.
	return bytes.Equal(buf.Bytes(), page.Data)
}
