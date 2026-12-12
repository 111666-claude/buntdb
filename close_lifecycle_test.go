package buntdb

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"
)

// openTestDB opens a persistent database in a fresh temporary directory.
func openTestDB(t *testing.T) (*DB, string) {
	t.Helper()
	dir, err := os.MkdirTemp("", "buntdb-close-")
	if err != nil {
		t.Fatal(err)
	}
	path := dir + "/data.db"
	db, err := Open(path)
	if err != nil {
		os.RemoveAll(dir)
		t.Fatal(err)
	}
	return db, dir
}

func mustSet(t *testing.T, db *DB, key, value string) {
	t.Helper()
	if err := db.Update(func(tx *Tx) error {
		_, _, err := tx.Set(key, value, nil)
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func getValue(db *DB, key string) (string, error) {
	var val string
	err := db.View(func(tx *Tx) error {
		var err error
		val, err = tx.Get(key)
		return err
	})
	return val, err
}

// A read-only snapshot that is already in flight must be allowed to finish in
// full while Close waits for it. New transactions are already rejected when
// the shutdown begins.
func TestCloseWaitsForInFlightSnapshot(t *testing.T) {
	db, dir := openTestDB(t)
	defer os.RemoveAll(dir)

	for i := 0; i < 50; i++ {
		mustSet(t, db, fmt.Sprintf("k%02d", i), fmt.Sprintf("v%02d", i))
	}
	if err := db.CreateIndex("vals", "*", IndexString); err != nil {
		t.Fatal(err)
	}

	snapshotStarted := make(chan struct{})
	releaseSnapshot := make(chan struct{})
	snapshotDone := make(chan error, 1)
	go func() {
		snapshotDone <- db.View(func(tx *Tx) error {
			close(snapshotStarted)
			<-releaseSnapshot
			// A complete scan of both the keys tree and the secondary
			// index must remain consistent while Close is pending.
			var n, idxN int
			if err := tx.Ascend("", func(key, value string) bool {
				if key != fmt.Sprintf("k%02d", n) {
					return false
				}
				n++
				return true
			}); err != nil {
				return err
			}
			if err := tx.Ascend("vals", func(key, value string) bool {
				idxN++
				return true
			}); err != nil {
				return err
			}
			if n != 50 || idxN != 50 {
				return fmt.Errorf("snapshot saw %d keys and %d index entries", n, idxN)
			}
			return nil
		})
	}()

	<-snapshotStarted
	closeResult := make(chan error, 1)
	go func() {
		closeResult <- db.Close()
	}()

	// While Close is waiting on the snapshot, every new transaction must be
	// rejected and the cached data must not change.
	deadline := time.Now().Add(2 * time.Second)
	for {
		var err error
		if err = db.View(func(tx *Tx) error { return nil }); err == ErrDatabaseClosed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("new transaction was not rejected during close: %v", err)
		}
		time.Sleep(time.Millisecond)
	}
	if err := db.Update(func(tx *Tx) error { return nil }); err != ErrDatabaseClosed {
		t.Fatalf("expected ErrDatabaseClosed, got %v", err)
	}

	// Close must still be blocked until the snapshot finishes.
	select {
	case err := <-closeResult:
		t.Fatalf("Close returned before the snapshot finished: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseSnapshot)
	if err := <-snapshotDone; err != nil {
		t.Fatalf("in-flight snapshot failed: %v", err)
	}
	if err := <-closeResult; err != nil {
		t.Fatalf("Close failed: %v", err)
	}
}

// Committed writes must survive a close and be readable after a restart. An
// uncommitted transaction that is in flight when Close begins must fail with
// a concrete error and must never become visible on disk.
func TestCloseCommitsBeforeSnapshotAndRejectsUncommitted(t *testing.T) {
	db, dir := openTestDB(t)
	defer os.RemoveAll(dir)

	mustSet(t, db, "committed", "yes")

	// Start a writable transaction and leave it open and uncommitted.
	tx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := tx.Set("uncommitted", "no", nil); err != nil {
		t.Fatal(err)
	}

	closeResult := make(chan error, 1)
	go func() { closeResult <- db.Close() }()

	// Wait until the shutdown has begun, then commit the pending transaction.
	deadline := time.Now().Add(2 * time.Second)
	for !db.isClosing() {
		if time.Now().After(deadline) {
			t.Fatal("close did not begin")
		}
		time.Sleep(time.Millisecond)
	}
	if err := tx.Commit(); err != ErrDatabaseClosed {
		t.Fatalf("expected ErrDatabaseClosed from uncommitted commit, got %v", err)
	}
	if err := <-closeResult; err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// The committed write must be visible after a restart, and the
	// uncommitted one must not be.
	db2, err := Open(dir + "/data.db")
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	if val, err := getValue(db2, "committed"); err != nil || val != "yes" {
		t.Fatalf("committed write missing after reopen: %q, %v", val, err)
	}
	if _, err := getValue(db2, "uncommitted"); err != ErrNotFound {
		t.Fatalf("uncommitted write leaked to disk: %v", err)
	}
}

// Every new transaction after a close is rejected with the same error, and
// the cached contents are left unchanged.
func TestCloseRejectsNewTransactions(t *testing.T) {
	db, dir := openTestDB(t)
	defer os.RemoveAll(dir)
	mustSet(t, db, "a", "1")

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	checks := map[string]error{
		"view":       db.View(func(tx *Tx) error { return nil }),
		"update":     db.Update(func(tx *Tx) error { return nil }),
		"begin":      func() error { _, err := db.Begin(false); return err }(),
		"beginWrite": func() error { _, err := db.Begin(true); return err }(),
		"createIdx":  db.CreateIndex("x", "*", IndexString),
		"dropIdx":    db.DropIndex("x"),
		"indexes":    func() error { _, err := db.Indexes(); return err }(),
		"save":       db.Save(&discardWriter{}),
		"load":       db.Load(&discardReader{}),
		"shrink":     db.Shrink(),
		"readConfig": func() error { var c Config; return db.ReadConfig(&c) }(),
		"setConfig":  db.SetConfig(Config{SyncPolicy: Never}),
	}
	for name, err := range checks {
		if err != ErrDatabaseClosed {
			t.Fatalf("%s: expected ErrDatabaseClosed, got %v", name, err)
		}
	}
}

type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }

type discardReader struct{}

func (discardReader) Read(p []byte) (int, error) { return 0, os.ErrClosed }

// A close whose final disk sync fails must report a stable, inspectable error.
// The failure is not allowed to turn into success on a later Close, and the
// database must remain closed.
func TestCloseSyncFailureIsStable(t *testing.T) {
	db, dir := openTestDB(t)
	defer os.RemoveAll(dir)
	mustSet(t, db, "a", "1")

	// Close the underlying descriptor to force the final sync and close to
	// fail. This simulates a disk-level failure during shutdown.
	if err := db.file.Close(); err != nil {
		t.Fatal(err)
	}
	err := db.Close()
	if err == nil {
		t.Fatal("expected a close error")
	}
	if !errors.Is(err, ErrCloseFailed) {
		t.Fatalf("expected ErrCloseFailed, got %v", err)
	}
	if errors.Is(err, ErrDatabaseClosed) {
		t.Fatalf("disk failure must not be classified as a clean close: %v", err)
	}
	// Repeated closes must keep reporting a failure, never success and never
	// a different classification.
	for i := 0; i < 3; i++ {
		again := db.Close()
		if again == nil {
			t.Fatalf("close %d reported success after a failed close", i+2)
		}
		if !errors.Is(again, ErrCloseFailed) {
			t.Fatalf("close %d changed classification: %v", i+2, again)
		}
	}
	// The database must remain closed.
	if err := db.Update(func(tx *Tx) error { return nil }); err != ErrDatabaseClosed {
		t.Fatalf("expected ErrDatabaseClosed after failed close, got %v", err)
	}
}

// Concurrent close calls all observe the same outcome and never report
// success after a failure.
func TestCloseConcurrent(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		db, dir := openTestDB(t)
		defer os.RemoveAll(dir)
		mustSet(t, db, "a", "1")

		const n = 16
		errs := make([]error, n)
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				errs[i] = db.Close()
			}(i)
		}
		close(start)
		wg.Wait()

		var successes int
		for _, err := range errs {
			switch err {
			case nil:
				successes++
			case ErrDatabaseClosed:
			default:
				t.Fatalf("unexpected close error: %v", err)
			}
		}
		if successes != 1 {
			t.Fatalf("expected exactly one successful close, got %d", successes)
		}
	})

	t.Run("failure", func(t *testing.T) {
		db, dir := openTestDB(t)
		defer os.RemoveAll(dir)
		mustSet(t, db, "a", "1")
		if err := db.file.Close(); err != nil {
			t.Fatal(err)
		}

		const n = 16
		errs := make([]error, n)
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				errs[i] = db.Close()
			}(i)
		}
		close(start)
		wg.Wait()

		for i, err := range errs {
			if err == nil {
				t.Fatalf("caller %d reported success after a failed close", i)
			}
			if !errors.Is(err, ErrCloseFailed) {
				t.Fatalf("caller %d got a different classification: %v", i, err)
			}
		}
	})
}

// Closing a database that was already closed stays idempotent: newer callers
// get ErrDatabaseClosed and never a nil success.
func TestCloseRepeatSuccess(t *testing.T) {
	db, dir := openTestDB(t)
	defer os.RemoveAll(dir)
	mustSet(t, db, "a", "1")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := db.Close(); err != ErrDatabaseClosed {
			t.Fatalf("repeat close %d: expected ErrDatabaseClosed, got %v", i+2, err)
		}
	}
}
