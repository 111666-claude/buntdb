package buntdb

import (
	"errors"
	"fmt"
	"testing"
)

// TestTxMigrationOldGenerationHandle verifies the cursor/lifecycle guarantee
// at the object level: a handle to the old index tree captured before a
// migration keeps pointing at the complete old generation through failed
// attempts and even after the same name is switched to a new generation.
func TestTxMigrationOldGenerationHandle(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	const n = 30
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("user:%03d", i)
		val := fmt.Sprintf(`{"rank":%d,"age":%d}`, n-i, i%11)
		if err := db.Update(func(tx *Tx) error {
			_, _, e := tx.Set(key, val, nil)
			return e
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.CreateIndex("idx_old", "user:*", IndexJSON("rank")); err != nil {
		t.Fatal(err)
	}

	// Capture the live old-generation index and its complete ordered cursor
	// view, exactly what a long-lived scan/cursor would retain.
	oldIdx := db.idxs["idx_old"]
	if oldIdx == nil || oldIdx.btr == nil {
		t.Fatal("old index tree missing")
	}
	oldLen := oldIdx.btr.Len()
	if oldLen != n {
		t.Fatalf("old index len = %d, want %d", oldLen, n)
	}
	captureOrder := func(idx *index) []string {
		var keys []string
		btreeAscend(idx.btr, func(item interface{}) bool {
			keys = append(keys, item.(*dbItem).key)
			return true
		})
		return keys
	}
	oldOrder := captureOrder(oldIdx)

	// Several failed migrations, including one that would have replaced the
	// same name. None may mutate the old index object or the map entry.
	failing := []IndexMigration{
		NewIndexMigration("idx_old", "user:*", IndexJSON("age")),
		NewIndexMigration("idx_new", "user:*", IndexJSON("age")),
		{Name: "idx_dup", Pattern: "*", Less: IndexString},
		{Name: "idx_dup", Pattern: "*", Less: IndexBinary},
	}
	for attempt := 0; attempt < 3; attempt++ {
		if err := db.MigrateIndexes(failing...); !errors.Is(err, ErrIndexExists) {
			t.Fatalf("attempt %d: want ErrIndexExists, got %v", attempt, err)
		}
		if db.idxs["idx_old"] != oldIdx {
			t.Fatalf("attempt %d: live map entry for idx_old was replaced on failure", attempt)
		}
		if oldIdx.btr.Len() != n {
			t.Fatalf("attempt %d: retained old cursor len = %d, want %d",
				attempt, oldIdx.btr.Len(), n)
		}
		if got := captureOrder(oldIdx); fmt.Sprint(got) != fmt.Sprint(oldOrder) {
			t.Fatalf("attempt %d: retained old cursor order changed", attempt)
		}
	}

	// An illegal-path failure aimed at the same name must also leave the
	// captured generation fully intact.
	if err := db.MigrateIndexes(
		NewIndexMigration("idx_other", "user:*", IndexJSON("age")),
		IndexMigration{Name: "idx_old", Pattern: "user:*", JSONPath: "bad..path"},
	); !errors.Is(err, ErrInvalidIndexPath) {
		t.Fatalf("want ErrInvalidIndexPath, got %v", err)
	}
	if db.idxs["idx_old"] != oldIdx {
		t.Fatal("illegal-path failure replaced the live old index")
	}
	if got := captureOrder(oldIdx); fmt.Sprint(got) != fmt.Sprint(oldOrder) {
		t.Fatal("old cursor order changed after illegal-path failure")
	}

	// The corrected migration switches the name to a new generation.
	good := []IndexMigration{
		mustInternalJSON(t, "idx_old", "user:*", "age"),
		mustInternalJSON(t, "idx_new", "user:*", "rank"),
	}
	if err := db.MigrateIndexes(good...); err != nil {
		t.Fatalf("corrected migration: %v", err)
	}

	newIdx := db.idxs["idx_old"]
	if newIdx == nil || newIdx == oldIdx {
		t.Fatal("idx_old should point at a fresh candidate generation after commit")
	}
	if newIdx.btr.Len() != n {
		t.Fatalf("new generation len = %d, want %d", newIdx.btr.Len(), n)
	}
	if names, err := db.Indexes(); err != nil || len(names) != 2 ||
		names[0] != "idx_new" || names[1] != "idx_old" {
		t.Fatalf("index topology after retry = %v, %v", names, err)
	}

	// The retained old cursor/handle still references the complete old
	// generation: the old tree was built detached and never mutated in place.
	if oldIdx.btr.Len() != n {
		t.Fatalf("retained old handle len after commit = %d, want %d", oldIdx.btr.Len(), n)
	}
	if got := captureOrder(oldIdx); fmt.Sprint(got) != fmt.Sprint(oldOrder) {
		t.Fatal("retained old cursor no longer points at the complete old generation")
	}

	// The live new generation is ordered by age and matches a fresh oracle
	// built directly from the key tree with the same comparator.
	var oracle []string
	ref := &index{name: "oracle", pattern: "user:*", less: IndexJSON("age"), db: db}
	ref.btr = btreeNew(lessCtx(ref))
	ref.rebuild()
	btreeAscend(ref.btr, func(item interface{}) bool {
		oracle = append(oracle, item.(*dbItem).key)
		return true
	})
	if got := captureOrder(newIdx); fmt.Sprint(got) != fmt.Sprint(oracle) {
		t.Fatalf("new generation differs from independent oracle:\ngot  %v\nwant %v", got, oracle)
	}
}

// TestTxMigrationEmptyAndClosed covers the basic guard rails of the Tx API.
func TestTxMigrationEmptyAndClosed(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.Update(func(tx *Tx) error {
		return tx.MigrateIndexes()
	}); err != nil {
		t.Fatalf("empty migration should be a no-op: %v", err)
	}

	rtx, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	if err := rtx.MigrateIndexes(NewIndexMigration("x", "*", IndexString)); !errors.Is(err, ErrTxNotWritable) {
		t.Fatalf("read-only tx migration: want ErrTxNotWritable, got %v", err)
	}
	_ = rtx.Rollback()

	wtx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	if err := wtx.MigrateIndexes(IndexMigration{Name: "", Pattern: "*"}); !errors.Is(err, ErrIndexExists) {
		t.Fatalf("empty name: want ErrIndexExists, got %v", err)
	}
	if err := wtx.Rollback(); err != nil {
		t.Fatal(err)
	}
}

func mustInternalJSON(t *testing.T, name, pattern, path string) IndexMigration {
	t.Helper()
	spec, err := NewJSONIndexMigration(name, pattern, path)
	if err != nil {
		t.Fatal(err)
	}
	return spec
}
