package buntdb_test

import (
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tidwall/buntdb"
)

// This file encodes the fixed acceptance sample for transactional index
// migration: one legacy index, two new indexes, a duplicate name and an
// illegal JSON path. It verifies both core gates:
//
//  1. after a successful migration the range/order results are identical to
//     an independently ordered key table and ordinary key read/write is
//     unchanged;
//  2. a failed migration never publishes a half-migrated generation, and a
//     corrected retry leaves exactly one complete new generation per name.

type migUser struct {
	key  string
	name string
	age  int
	city string
	rank int
}

// migSampleUsers deliberately includes ages whose numeric order differs from
// lexicographic order (9, 10, 2) and repeated cities/names.
var migSampleUsers = []migUser{
	{"user:001", "alice", 30, "BJ", 100},
	{"user:002", "bob", 9, "SH", 200},
	{"user:003", "carol", 10, "BJ", 50},
	{"user:004", "dave", 2, "GZ", 300},
	{"user:005", "eve", 25, "SH", 150},
	{"user:006", "frank", 40, "GZ", 10},
	{"user:007", "grace", 7, "BJ", 250},
	{"user:008", "heidi", 33, "SH", 75},
	{"user:009", "ivan", 18, "GZ", 125},
	{"user:010", "judy", 18, "BJ", 90},
	{"user:011", "karl", 45, "SH", 10},
	{"user:012", "laura", 27, "GZ", 200},
}

func migUserValue(u migUser) string {
	return fmt.Sprintf(`{"name":%q,"age":%d,"city":%q,"rank":%d}`,
		u.name, u.age, u.city, u.rank)
}

type migKV struct {
	key string
	val string
}

// migIndexLess mirrors the ordering rule of a buntdb index b-tree: the
// index comparator decides value order; incomparable (equal) values fall
// back to the unique key ordering.
func migIndexLess(cmp func(a, b string) bool, a, b migKV) bool {
	if cmp(a.val, b.val) {
		return true
	}
	if cmp(b.val, a.val) {
		return false
	}
	return a.key < b.key
}

// migReferenceOrder returns the keys of items matching pattern, ordered by
// cmp exactly as a buntdb index with that comparator would. It is the
// independent key table used as the oracle for migrated indexes.
func migReferenceOrder(t *testing.T, db *buntdb.DB, pattern, path string) []string {
	t.Helper()
	cmp := buntdb.IndexJSON(path)
	var items []migKV
	if err := db.View(func(tx *buntdb.Tx) error {
		return tx.Ascend("", func(key, value string) bool {
			if buntdb.Match(key, pattern) {
				items = append(items, migKV{key: key, val: value})
			}
			return true
		})
	}); err != nil {
		t.Fatalf("reference scan: %v", err)
	}
	sort.SliceStable(items, func(i, j int) bool {
		return migIndexLess(cmp, items[i], items[j])
	})
	keys := make([]string, len(items))
	for i, it := range items {
		keys[i] = it.key
	}
	return keys
}

// migScanIndex collects the keys produced by a full Ascend over index.
func migScanIndex(t *testing.T, db *buntdb.DB, index string) []string {
	t.Helper()
	var keys []string
	if err := db.View(func(tx *buntdb.Tx) error {
		return tx.Ascend(index, func(key, value string) bool {
			keys = append(keys, key)
			return true
		})
	}); err != nil {
		t.Fatalf("scan index %q: %v", index, err)
	}
	return keys
}

// migScanRange collects keys from AscendRange using JSON-document pivots.
func migScanRange(t *testing.T, db *buntdb.DB, index, loPivot, hiPivot string) []string {
	t.Helper()
	var keys []string
	if err := db.View(func(tx *buntdb.Tx) error {
		return tx.AscendRange(index, loPivot, hiPivot,
			func(key, value string) bool {
				keys = append(keys, key)
				return true
			})
	}); err != nil {
		t.Fatalf("range scan %q [%s,%s): %v", index, loPivot, hiPivot, err)
	}
	return keys
}

// migReferenceRange computes the expected AscendRange result against the
// independent ordered table, replicating the index pivot boundary rules.
func migReferenceRange(t *testing.T, db *buntdb.DB, pattern, path, loPivot, hiPivot string) []string {
	t.Helper()
	cmp := buntdb.IndexJSON(path)
	ordered := migReferenceOrder(t, db, pattern, path)
	values := make(map[string]string)
	if err := db.View(func(tx *buntdb.Tx) error {
		return tx.Ascend("", func(key, value string) bool {
			values[key] = value
			return true
		})
	}); err != nil {
		t.Fatal(err)
	}
	lo := migKV{key: "", val: loPivot}
	hi := migKV{key: "", val: hiPivot}
	var out []string
	for _, key := range ordered {
		cur := migKV{key: key, val: values[key]}
		// Ascend(lowerPivot) starts at the first item not less than lo;
		// the upper callback keeps items strictly less than hi.
		if migIndexLess(cmp, cur, lo) {
			continue
		}
		if !migIndexLess(cmp, cur, hi) {
			continue
		}
		out = append(out, key)
	}
	return out
}

func migSeedSample(t *testing.T, db *buntdb.DB) {
	t.Helper()
	err := db.Update(func(tx *buntdb.Tx) error {
		for _, u := range migSampleUsers {
			if _, _, err := tx.Set(u.key, migUserValue(u), nil); err != nil {
				return err
			}
		}
		// Ordinary (non-JSON) keys that must keep working unchanged.
		for k, v := range map[string]string{
			"plain:a": "alpha",
			"plain:b": "beta",
			"plain:c": "3",
		} {
			if _, _, err := tx.Set(k, v, nil); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
}

func migMustJSON(t *testing.T, name, pattern, path string) buntdb.IndexMigration {
	t.Helper()
	spec, err := buntdb.NewJSONIndexMigration(name, pattern, path)
	if err != nil {
		t.Fatalf("NewJSONIndexMigration(%q): %v", path, err)
	}
	return spec
}

func migAssertIndexes(t *testing.T, db *buntdb.DB, want []string) {
	t.Helper()
	got, err := db.Indexes()
	if err != nil {
		t.Fatalf("Indexes: %v", err)
	}
	if len(got) != len(want) {
		t.Fatalf("indexes = %v, want %v (no duplicate registrations allowed)", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("indexes = %v, want sorted %v", got, want)
		}
	}
}

// migGet reads a key inside a managed read-only transaction and fails the
// test on any error.
func migGet(t *testing.T, db *buntdb.DB, key string) string {
	t.Helper()
	v, err := migGetErr(db, key)
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	return v
}

// migGetErr reads a key and returns the value together with the transaction
// error (for asserting ErrNotFound).
func migGetErr(db *buntdb.DB, key string) (string, error) {
	var val string
	err := db.View(func(tx *buntdb.Tx) error {
		v, e := tx.Get(key)
		if e != nil {
			return e
		}
		val = v
		return nil
	})
	return val, err
}

// TestTransactionIndexMigrationSample is the fixed sample from the task:
// one legacy index, two new indexes, a duplicate name and an illegal path.
func TestTransactionIndexMigrationSample(t *testing.T) {
	db, err := buntdb.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	migSeedSample(t, db)

	// The legacy generation: same name "idx_users" ordered by the legacy
	// rank field. The successful migration redefines this same name on age.
	if err := db.CreateIndex("idx_users", "user:*", buntdb.IndexJSON("rank")); err != nil {
		t.Fatal(err)
	}
	migAssertIndexes(t, db, []string{"idx_users"})

	oldRankWant := migReferenceOrder(t, db, "user:*", "rank")
	oldRankGot := migScanIndex(t, db, "idx_users")
	if fmt.Sprint(oldRankGot) != fmt.Sprint(oldRankWant) {
		t.Fatalf("legacy index order mismatch:\ngot  %v\nwant %v", oldRankGot, oldRankWant)
	}

	// Ordinary key reads before migration.
	if v := migGet(t, db, "plain:a"); v != "alpha" {
		t.Fatalf("plain:a = %q, want alpha", v)
	}

	// --- Negative sample 1: duplicate name inside the plan. ---------------
	dupPlan := []buntdb.IndexMigration{
		migMustJSON(t, "idx_users", "user:*", "age"),
		migMustJSON(t, "idx_name", "user:*", "name"),
		migMustJSON(t, "idx_city", "user:*", "city"),
		{Name: "idx_dup", Pattern: "user:*", JSONPath: "name"},
		{Name: "idx_dup", Pattern: "user:*", JSONPath: "city"},
	}
	if err := db.MigrateIndexes(dupPlan...); !errors.Is(err, buntdb.ErrIndexExists) {
		t.Fatalf("duplicate-name migration: expected ErrIndexExists, got %v", err)
	}
	migAssertIndexes(t, db, []string{"idx_users"})
	if got := migScanIndex(t, db, "idx_users"); fmt.Sprint(got) != fmt.Sprint(oldRankWant) {
		t.Fatalf("old generation changed after duplicate-name failure:\ngot  %v\nwant %v", got, oldRankWant)
	}

	// --- Negative sample 2: illegal JSON path. ----------------------------
	badPathPlan := []buntdb.IndexMigration{
		migMustJSON(t, "idx_name", "user:*", "name"),
		migMustJSON(t, "idx_city", "user:*", "city"),
		{Name: "idx_badpath", Pattern: "user:*", JSONPath: "a..b"},
	}
	if err := db.MigrateIndexes(badPathPlan...); !errors.Is(err, buntdb.ErrInvalidIndexPath) {
		t.Fatalf("illegal-path migration: expected ErrInvalidIndexPath, got %v", err)
	}
	migAssertIndexes(t, db, []string{"idx_users"})
	if got := migScanIndex(t, db, "idx_users"); fmt.Sprint(got) != fmt.Sprint(oldRankWant) {
		t.Fatalf("old generation changed after illegal-path failure")
	}
	if _, err := buntdb.NewJSONIndexMigration("x", "*", "a..b"); !errors.Is(err, buntdb.ErrInvalidIndexPath) {
		t.Fatalf("constructor should reject illegal path, got %v", err)
	}
	for _, good := range []string{"name.last", "age", "items.0.name", "friends.#.first"} {
		if _, err := buntdb.NewJSONIndexMigration("x", "*", good); err != nil {
			t.Fatalf("legal path %q rejected: %v", good, err)
		}
	}

	// --- Negative sample 3: a rebuild that fails (panicking comparator). --
	panicPlan := []buntdb.IndexMigration{
		migMustJSON(t, "idx_name", "user:*", "name"),
		{
			Name:    "idx_boom",
			Pattern: "user:*",
			Less: func(a, b string) bool {
				// A definition whose comparator cannot survive the data.
				if strings.Contains(a, "BOOM") || strings.Contains(b, "BOOM") {
					panic("boom from comparator")
				}
				return a < b
			},
		},
	}
	// Seed a document that drives the panicking comparator.
	if err := db.Update(func(tx *buntdb.Tx) error {
		_, _, err := tx.Set("user:999", `{"name":"BOOM"}`, nil)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.MigrateIndexes(panicPlan...); err == nil {
		t.Fatal("expected rebuild failure to abort migration")
	}
	migAssertIndexes(t, db, []string{"idx_users"})
	// The BOOM-trigger document matches the legacy index's "user:*" pattern
	// and was committed by an ordinary write, so the still-serving old
	// generation contains it; recompute the expected order against the
	// current key tree instead of the pre-insert snapshot.
	oldRankWant = migReferenceOrder(t, db, "user:*", "rank")
	if got := migScanIndex(t, db, "idx_users"); fmt.Sprint(got) != fmt.Sprint(oldRankWant) {
		t.Fatalf("old generation changed after rebuild failure:\ngot  %v\nwant %v", got, oldRankWant)
	}
	// The data write that seeded the panic trigger is ordinary data and is
	// independent of the failed index migration; it must remain readable.
	if v := migGet(t, db, "user:999"); v != `{"name":"BOOM"}` {
		t.Fatalf("panic-trigger data = %q", v)
	}

	// --- Corrected retry: one complete new generation. --------------------
	goodPlan := []buntdb.IndexMigration{
		migMustJSON(t, "idx_users", "user:*", "age"), // same-name upgrade
		migMustJSON(t, "idx_name", "user:*", "name"),
		migMustJSON(t, "idx_city", "user:*", "city"),
	}
	if err := db.MigrateIndexes(goodPlan...); err != nil {
		t.Fatalf("corrected migration retry: %v", err)
	}
	migAssertIndexes(t, db, []string{"idx_city", "idx_name", "idx_users"})

	// Gate 1: every migrated index is identical to its independent table.
	for _, tc := range []struct {
		index, path string
	}{
		{"idx_users", "age"},
		{"idx_name", "name"},
		{"idx_city", "city"},
	} {
		want := migReferenceOrder(t, db, "user:*", tc.path)
		got := migScanIndex(t, db, tc.index)
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("index %q full order mismatch:\ngot  %v\nwant %v", tc.index, got, want)
		}
	}

	// Range queries against JSON-document pivots must match the oracle.
	rangeCases := []struct {
		index, path, lo, hi string
	}{
		{"idx_users", "age", `{"age":10}`, `{"age":30}`}, // [10,30): 10,18,18,25,27
		{"idx_users", "age", `{"age":2}`, `{"age":10}`},  // [2,10): 2,7,9
		{"idx_name", "name", `{"name":"c"}`, `{"name":"j"}`},
		{"idx_city", "city", `{"city":"BJ"}`, `{"city":"GZ"}`},
	}
	for _, rc := range rangeCases {
		want := migReferenceRange(t, db, "user:*", rc.path, rc.lo, rc.hi)
		got := migScanRange(t, db, rc.index, rc.lo, rc.hi)
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("range %s [%s,%s) mismatch:\ngot  %v\nwant %v",
				rc.index, rc.lo, rc.hi, got, want)
		}
	}

	// Explicitly assert the numeric age range content (the 9/10/2 trap).
	gotAges := migScanRange(t, db, "idx_users", `{"age":10}`, `{"age":30}`)
	wantAges := []string{"user:003", "user:009", "user:010", "user:005", "user:012"}
	if fmt.Sprint(gotAges) != fmt.Sprint(wantAges) {
		t.Fatalf("age [10,30) = %v, want %v", gotAges, wantAges)
	}

	// Ordinary key reads/writes are unchanged and keep feeding the new
	// indexes after the switch.
	if err := db.Update(func(tx *buntdb.Tx) error {
		if _, _, err := tx.Set("plain:d", "delta", nil); err != nil {
			return err
		}
		if _, _, err := tx.Set("user:013", migUserValue(migUser{
			key: "user:013", name: "zoe", age: 1, city: "SH", rank: 1,
		}), nil); err != nil {
			return err
		}
		if _, err := tx.Delete("plain:c"); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatalf("post-migration writes: %v", err)
	}
	if v := migGet(t, db, "plain:d"); v != "delta" {
		t.Fatalf("plain:d = %q, want delta", v)
	}
	if _, err := migGetErr(db, "plain:c"); !errors.Is(err, buntdb.ErrNotFound) {
		t.Fatalf("plain:c after delete: expected ErrNotFound, got %v", err)
	}
	// The newly written user participates in the new age index. The range
	// is half-open [0,3), which includes age 1 (user:013) and age 2 (user:004).
	got := migScanRange(t, db, "idx_users", `{"age":0}`, `{"age":3}`)
	if len(got) != 2 || got[0] != "user:013" || got[1] != "user:004" {
		t.Fatalf("new write not correctly indexed: %v", got)
	}
}

// TestTransactionIndexMigrationRetryLifecycle proves that a failed same-name
// rebuild leaves no duplicate registration and that subsequent legacy
// ReplaceIndex and corrected migration calls each end with one generation.
func TestTransactionIndexMigrationRetryLifecycle(t *testing.T) {
	db, err := buntdb.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Update(func(tx *buntdb.Tx) error {
		for _, u := range migSampleUsers[:6] {
			if _, _, err := tx.Set(u.key, migUserValue(u), nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateIndex("idx_old", "user:*", buntdb.IndexJSON("rank")); err != nil {
		t.Fatal(err)
	}

	// A migration that attempts a same-name upgrade of idx_old but also
	// contains a duplicate pair fails as a whole.
	failing := []buntdb.IndexMigration{
		migMustJSON(t, "idx_old", "user:*", "age"),
		migMustJSON(t, "idx_new", "user:*", "name"),
		{Name: "idx_dup", Pattern: "*", Less: buntdb.IndexString},
		{Name: "idx_dup", Pattern: "*", Less: buntdb.IndexBinary},
	}
	if err := db.MigrateIndexes(failing...); !errors.Is(err, buntdb.ErrIndexExists) {
		t.Fatalf("expected ErrIndexExists, got %v", err)
	}
	migAssertIndexes(t, db, []string{"idx_old"})

	// The legacy same-name rebuild path must also register exactly once.
	if err := db.ReplaceIndex("idx_old", "user:*", buntdb.IndexJSON("age")); err != nil {
		t.Fatalf("ReplaceIndex after failed migration: %v", err)
	}
	migAssertIndexes(t, db, []string{"idx_old"})
	want := migReferenceOrder(t, db, "user:*", "age")
	if got := migScanIndex(t, db, "idx_old"); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("ReplaceIndex result mismatch:\ngot  %v\nwant %v", got, want)
	}

	// Now the corrected multi-index retry.
	retry := []buntdb.IndexMigration{
		migMustJSON(t, "idx_old", "user:*", "age"),
		migMustJSON(t, "idx_new", "user:*", "name"),
	}
	if err := db.MigrateIndexes(retry...); err != nil {
		t.Fatalf("retry migration: %v", err)
	}
	migAssertIndexes(t, db, []string{"idx_new", "idx_old"})

	// Re-applying the same plan must replace in place, never duplicate.
	if err := db.MigrateIndexes(retry...); err != nil {
		t.Fatalf("idempotent re-migration: %v", err)
	}
	migAssertIndexes(t, db, []string{"idx_new", "idx_old"})
	if names, _ := db.Indexes(); len(names) != 2 {
		t.Fatalf("duplicate registrations after re-apply: %v", names)
	}
}

// TestTransactionIndexMigrationGroupsWithDataWrites verifies Tx-level
// atomicity: writes performed in the same transaction as a failed migration
// roll back together, while a successful grouped transaction commits both.
func TestTransactionIndexMigrationGroupsWithDataWrites(t *testing.T) {
	db, err := buntdb.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	migSeedSample(t, db)
	if err := db.CreateIndex("idx_old", "user:*", buntdb.IndexJSON("rank")); err != nil {
		t.Fatal(err)
	}

	// Failed migration inside a writable Update: the Set before it must
	// roll back as well.
	err = db.Update(func(tx *buntdb.Tx) error {
		if _, _, err := tx.Set("tx:rollback", "gone", nil); err != nil {
			return err
		}
		return tx.MigrateIndexes(
			migMustJSON(t, "idx_new", "user:*", "name"),
			buntdb.IndexMigration{Name: "idx_bad", Pattern: "*", JSONPath: "no..way"},
		)
	})
	if !errors.Is(err, buntdb.ErrInvalidIndexPath) {
		t.Fatalf("grouped failure: expected ErrInvalidIndexPath, got %v", err)
	}
	if _, err := migGetErr(db, "tx:rollback"); !errors.Is(err, buntdb.ErrNotFound) {
		t.Fatalf("grouped write was not rolled back: %v", err)
	}
	migAssertIndexes(t, db, []string{"idx_old"})

	// Successful grouping: data write and migration commit together.
	if err := db.Update(func(tx *buntdb.Tx) error {
		if _, _, err := tx.Set("tx:commit", "here", nil); err != nil {
			return err
		}
		return tx.MigrateIndexes(migMustJSON(t, "idx_new", "user:*", "name"))
	}); err != nil {
		t.Fatalf("grouped success: %v", err)
	}
	if v := migGet(t, db, "tx:commit"); v != "here" {
		t.Fatalf("grouped commit value = %q, want here", v)
	}
	migAssertIndexes(t, db, []string{"idx_new", "idx_old"})
	if got := migScanIndex(t, db, "idx_new"); len(got) != len(migSampleUsers) {
		t.Fatalf("idx_new has %d entries, want %d", len(got), len(migSampleUsers))
	}
}

// TestTransactionIndexMigrationConcurrentReaders runs readers against the
// old generation while failing migrations are attempted, then against the
// new generation after the atomic switch, with concurrent ordinary writers.
// Run with -race in addition to the normal suite.
func TestTransactionIndexMigrationConcurrentReaders(t *testing.T) {
	db, err := buntdb.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	const n = 200
	if err := db.Update(func(tx *buntdb.Tx) error {
		for i := 0; i < n; i++ {
			u := migUser{
				key:  fmt.Sprintf("user:%03d", i),
				name: fmt.Sprintf("name%03d", i),
				age:  i % 50,
				city: []string{"BJ", "SH", "GZ"}[i%3],
				rank: n - i,
			}
			if _, _, err := tx.Set(u.key, migUserValue(u), nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateIndex("idx_age", "user:*", buntdb.IndexJSON("age")); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var readerErr int64
	var readerChecks int64
	var wg sync.WaitGroup
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				err := db.View(func(tx *buntdb.Tx) error {
					count := 0
					if err := tx.Ascend("idx_age", func(key, value string) bool {
						count++
						return true
					}); err != nil {
						return err
					}
					atomic.AddInt64(&readerChecks, 1)
					if count != n {
						return fmt.Errorf("old index count = %d, want %d", count, n)
					}
					return nil
				})
				if err != nil {
					atomic.AddInt64(&readerErr, 1)
					return
				}
			}
		}()
	}

	// Concurrent ordinary writers on unrelated keys.
	var writerErr int64
	var wwg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wwg.Add(1)
		go func(w int) {
			defer wwg.Done()
			for i := 0; i < 25; i++ {
				key := fmt.Sprintf("plain:w%d:%d", w, i)
				if err := db.Update(func(tx *buntdb.Tx) error {
					_, _, err := tx.Set(key, fmt.Sprintf("v%d", i), nil)
					return err
				}); err != nil {
					atomic.AddInt64(&writerErr, 1)
					return
				}
			}
		}(w)
	}

	// Repeated failed migrations must never disturb the serving generation.
	bad := []buntdb.IndexMigration{
		migMustJSON(t, "idx_name", "user:*", "name"),
		{Name: "idx_bad", Pattern: "*", JSONPath: "x..y"},
	}
	for i := 0; i < 20; i++ {
		if err := db.MigrateIndexes(bad...); !errors.Is(err, buntdb.ErrInvalidIndexPath) {
			t.Errorf("attempt %d: expected path error, got %v", i, err)
		}
	}
	if atomic.LoadInt64(&readerErr) != 0 {
		t.Fatalf("concurrent readers saw %d errors during failed migrations", readerErr)
	}

	// The successful atomic switch.
	good := []buntdb.IndexMigration{
		migMustJSON(t, "idx_age", "user:*", "age"),
		migMustJSON(t, "idx_name", "user:*", "name"),
		migMustJSON(t, "idx_city", "user:*", "city"),
	}
	if err := db.MigrateIndexes(good...); err != nil {
		t.Fatalf("concurrent migration: %v", err)
	}
	close(stop)
	wg.Wait()
	wwg.Wait()
	if atomic.LoadInt64(&readerErr) != 0 {
		t.Fatalf("readers observed %d errors", readerErr)
	}
	if atomic.LoadInt64(&writerErr) != 0 {
		t.Fatalf("writers observed %d errors", writerErr)
	}
	if atomic.LoadInt64(&readerChecks) == 0 {
		t.Fatal("reader goroutines never ran")
	}

	// After commit the new generation is fully consistent with the oracle.
	for _, tc := range []struct{ index, path string }{
		{"idx_age", "age"}, {"idx_name", "name"}, {"idx_city", "city"},
	} {
		want := migReferenceOrder(t, db, "user:*", tc.path)
		got := migScanIndex(t, db, tc.index)
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("post-switch %s mismatch", tc.index)
		}
	}
}

// TestTransactionIndexMigrationPersisted ensures a failed migration leaves
// the persisted data file usable and a successful migration does not corrupt
// the AOF across reopen. Index definitions are rebuilt by the caller after
// reopen, matching buntdb's normal index lifecycle.
func TestTransactionIndexMigrationPersisted(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bunt.db")

	db, err := buntdb.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	migSeedSample(t, db)
	if err := db.CreateIndex("idx_users", "user:*", buntdb.IndexJSON("rank")); err != nil {
		t.Fatal(err)
	}
	if err := db.MigrateIndexes(
		migMustJSON(t, "idx_name", "user:*", "name"),
		buntdb.IndexMigration{Name: "idx_bad", Pattern: "*", JSONPath: "bad..path"},
	); !errors.Is(err, buntdb.ErrInvalidIndexPath) {
		t.Fatalf("expected path failure, got %v", err)
	}
	var v string
	if err := db.View(func(tx *buntdb.Tx) error {
		var e error
		v, e = tx.Get("user:004")
		return e
	}); err != nil || v != migUserValue(migSampleUsers[3]) {
		t.Fatalf("data after failed persisted migration: %q %v", v, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db2, err := buntdb.Open(path)
	if err != nil {
		t.Fatalf("reopen after failed migration: %v", err)
	}
	var v2 string
	if err := db2.View(func(tx *buntdb.Tx) error {
		var e error
		v2, e = tx.Get("plain:a")
		return e
	}); err != nil || v2 != "alpha" {
		t.Fatalf("persisted plain:a = %q, %v", v2, err)
	}
	if err := db2.CreateIndex("idx_users", "user:*", buntdb.IndexJSON("rank")); err != nil {
		t.Fatal(err)
	}
	if err := db2.MigrateIndexes(
		migMustJSON(t, "idx_users", "user:*", "age"),
		migMustJSON(t, "idx_name", "user:*", "name"),
	); err != nil {
		t.Fatalf("persisted successful migration: %v", err)
	}
	want := migReferenceOrder(t, db2, "user:*", "age")
	if got := migScanIndex(t, db2, "idx_users"); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatal("persisted migration order mismatch")
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}

	db3, err := buntdb.Open(path)
	if err != nil {
		t.Fatalf("reopen after successful migration: %v", err)
	}
	defer db3.Close()
	for _, u := range migSampleUsers {
		var v3 string
		if err := db3.View(func(tx *buntdb.Tx) error {
			var e error
			v3, e = tx.Get(u.key)
			return e
		}); err != nil || v3 != migUserValue(u) {
			t.Fatalf("reopened %s = %q, %v", u.key, v3, err)
		}
	}
}

// TestTransactionIndexMigrationSpatial covers the r-tree candidate path.
func TestTransactionIndexMigrationSpatial(t *testing.T) {
	db, err := buntdb.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	points := map[string]string{
		"p1": buntdb.Point(0, 0),
		"p2": buntdb.Point(10, 10),
		"p3": buntdb.Point(5, 5),
	}
	if err := db.Update(func(tx *buntdb.Tx) error {
		for k, v := range points {
			if _, _, err := tx.Set(k, v, nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	spec := buntdb.NewSpatialIndexMigration("geo", "*", buntdb.IndexRect)
	if err := db.MigrateIndexes(spec); err != nil {
		t.Fatalf("spatial migration: %v", err)
	}
	var hits []string
	if err := db.View(func(tx *buntdb.Tx) error {
		return tx.Intersects("geo", buntdb.Rect([]float64{4, 4}, []float64{6, 6}),
			func(key, value string) bool {
				hits = append(hits, key)
				return true
			})
	}); err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0] != "p3" {
		t.Fatalf("spatial intersection hits = %v, want [p3]", hits)
	}
}
