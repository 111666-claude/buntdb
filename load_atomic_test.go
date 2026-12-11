package buntdb

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// restoreRespCmd encodes a command in the RESP format used by backup files.
func restoreRespCmd(args ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(arg), arg)
	}
	return b.String()
}

// restoreFingerprint captures everything an observer is allowed to depend on:
// the index list, every index enumeration, key order, index range queries, and
// expirations. Comparing fingerprints across a restore verifies that no
// partial generation was ever published.
func restoreFingerprint(t *testing.T, db *DB) string {
	t.Helper()
	fp, err := restoreFingerprintErr(db)
	if err != nil {
		t.Fatal(err)
	}
	return fp
}

func restoreFingerprintErr(db *DB) (string, error) {
	var b strings.Builder
	err := db.View(func(tx *Tx) error {
		names, err := tx.Indexes()
		if err != nil {
			return err
		}
		fmt.Fprintf(&b, "indexes=%s\n", strings.Join(names, ","))
		for _, name := range names {
			fmt.Fprintf(&b, "index:%s:", name)
			if err := tx.Ascend(name, func(key, val string) bool {
				fmt.Fprintf(&b, "%s=%s;", key, val)
				return true
			}); err != nil {
				return err
			}
			b.WriteByte('\n')
		}
		fmt.Fprintf(&b, "keys:")
		if err := tx.Ascend("", func(key, val string) bool {
			fmt.Fprintf(&b, "%s=%s;", key, val)
			return true
		}); err != nil {
			return err
		}
		b.WriteByte('\n')
		fmt.Fprintf(&b, "range:")
		if err := tx.AscendRange("", "old:", "user;",
			func(key, val string) bool {
				fmt.Fprintf(&b, "%s=%s;", key, val)
				return true
			}); err != nil {
			return err
		}
		b.WriteByte('\n')
		fmt.Fprintf(&b, "idxrange:")
		if err := tx.AscendRange("ages", "10", "20",
			func(key, val string) bool {
				fmt.Fprintf(&b, "%s=%s;", key, val)
				return true
			}); err != nil {
			return err
		}
		b.WriteByte('\n')
		if _, err := tx.Get("user:exp"); err == ErrNotFound {
			b.WriteString("expired=absent\n")
		} else if err != nil {
			return err
		} else {
			b.WriteString("expired=present\n")
		}
		n, err := tx.Len()
		if err != nil {
			return err
		}
		fmt.Fprintf(&b, "len=%d\n", n)
		return nil
	})
	if err != nil {
		return "", err
	}
	return b.String(), nil
}

func restoreOldSnapshot(t *testing.T, db *DB) {
	t.Helper()
	if err := db.CreateIndex("ages", "user:*", IndexInt); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		for key, val := range map[string]string{
			"old:a": "1", "old:b": "2", "user:old": "100",
		} {
			if _, _, err := tx.Set(key, val, nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// restoreBackup builds the replacement backup: overwrites, new keys, an
// in-backup delete, an already-expired entry, and a live expiry.
func restoreBackup(future, past time.Time) string {
	var b strings.Builder
	b.WriteString(restoreRespCmd("set", "user:1", "30"))
	b.WriteString(restoreRespCmd("set", "user:2", "10"))
	b.WriteString(restoreRespCmd("set", "user:3", "20"))
	b.WriteString(restoreRespCmd("set", "user:ttl", "15",
		"ae", fmt.Sprintf("%d", future.Unix())))
	b.WriteString(restoreRespCmd("set", "user:exp", "5",
		"ae", fmt.Sprintf("%d", past.Unix())))
	// deleted within the same backup generation: must never be published.
	b.WriteString(restoreRespCmd("set", "user:scratch", "7"))
	b.WriteString(restoreRespCmd("del", "user:scratch"))
	// keys that only existed in the old generation.
	b.WriteString(restoreRespCmd("del", "old:a"))
	b.WriteString(restoreRespCmd("set", "old:b", "overwritten"))
	return b.String()
}

func restoreExpectedFingerprint() string {
	return "indexes=ages\n" +
		"index:ages:user:2=10;user:ttl=15;user:3=20;user:1=30;\n" +
		"keys:old:b=overwritten;user:1=30;user:2=10;user:3=20;" +
		"user:ttl=15;\n" +
		"range:old:b=overwritten;user:1=30;user:2=10;user:3=20;" +
		"user:ttl=15;\n" +
		"idxrange:user:2=10;user:ttl=15;\n" +
		"expired=absent\n" +
		"len=5\n"
}

func TestLoadAtomicTruncatedBackup(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	restoreOldSnapshot(t, db)

	old := restoreFingerprint(t, db)
	if old != "indexes=ages\n"+
		"index:ages:user:old=100;\n"+
		"keys:old:a=1;old:b=2;user:old=100;\n"+
		"range:old:a=1;old:b=2;user:old=100;\n"+
		"idxrange:\n"+
		"expired=absent\n"+
		"len=3\n" {
		t.Fatalf("unexpected old snapshot:\n%s", old)
	}

	now := time.Now()
	full := restoreBackup(now.Add(time.Hour), now.Add(-time.Hour))
	// Cut the backup in the middle of the final `set old:b` command so that
	// every earlier key was already readable when the parser hits the tail.
	truncated := full[:len(full)-12]
	if !strings.Contains(truncated, "user:ttl") {
		t.Fatal("test backup did not include earlier keys before the cut")
	}
	for i := 0; i < 3; i++ {
		if err := db.Load(strings.NewReader(truncated)); err == nil {
			t.Fatal("expected truncated backup to fail")
		}
		if got := restoreFingerprint(t, db); got != old {
			t.Fatalf("failed load published a partial generation:\n%s", got)
		}
	}

	// Retry with the intact backup: exactly one generation switch.
	if err := db.Load(strings.NewReader(full)); err != nil {
		t.Fatal(err)
	}
	expected := restoreExpectedFingerprint()
	if got := restoreFingerprint(t, db); got != expected {
		t.Fatalf("expected:\n%s\ngot:\n%s", expected, got)
	}

	// Submitting the same restore again must yield the same key set.
	if err := db.Load(strings.NewReader(full)); err != nil {
		t.Fatal(err)
	}
	if got := restoreFingerprint(t, db); got != expected {
		t.Fatalf("repeated restore changed state:\n%s", got)
	}
}

func TestLoadGenerationsVisibleToReaders(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	restoreOldSnapshot(t, db)
	old := restoreFingerprint(t, db)

	now := time.Now()
	full := restoreBackup(now.Add(time.Hour), now.Add(-time.Hour))
	expected := restoreExpectedFingerprint()

	var mu sync.Mutex
	seen := map[string]bool{}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			fp, err := restoreFingerprintErr(db)
			if err != nil {
				// A transaction may race with a restore in progress only if
				// a partial generation leaked; report it below.
				fp = "ERROR:" + err.Error()
			}
			mu.Lock()
			seen[fp] = true
			mu.Unlock()
			time.Sleep(time.Millisecond)
		}
	}()

	for i := 0; i < 20; i++ {
		// Alternate failing and succeeding restores; readers may only ever
		// observe the complete old or complete new generation.
		if err := db.Load(strings.NewReader(full[:len(full)-12])); err == nil {
			t.Fatal("expected truncated backup to fail")
		}
		if err := db.Load(strings.NewReader(full)); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	for fp := range seen {
		if fp != old && fp != expected {
			t.Fatalf("reader observed a partial generation:\n%s", fp)
		}
	}
	if !seen[expected] {
		t.Fatalf("reader never observed the new generation")
	}
}

func TestLoadPersistentUnchanged(t *testing.T) {
	db, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.persist = true
	if err := db.Load(strings.NewReader("")); err != ErrPersistenceActive {
		t.Fatalf("expected ErrPersistenceActive, got %v", err)
	}
	db.persist = false
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Load(strings.NewReader("")); err != ErrDatabaseClosed {
		t.Fatalf("expected ErrDatabaseClosed, got %v", err)
	}
}
