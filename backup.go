package buntdb

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"hash/fnv"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/tidwall/btree"
)

// Bounded pagination defaults and hard limits used by snapshot backups.
const (
	// backupDefaultPageSize is the maximum number of items returned on a
	// single backup page when the caller does not specify one.
	backupDefaultPageSize = 128
	// backupMaxPageSize is the hard ceiling for any requested page size.
	backupMaxPageSize = 128
	// backupMaxPageBuffer is the hard ceiling for the per-page serialization
	// scratch buffer. A page flushes as soon as either the item count or the
	// serialized byte size reaches its limit.
	backupMaxPageBuffer = 16 * 1024
	// backupCursorVersion is the first byte of every encoded cursor so that
	// future cursor formats can be distinguished.
	backupCursorVersion = byte(1)
)

// ErrBackupCursor is returned when a backup cursor cannot be decoded, belongs
// to a different snapshot, or was produced with different paging parameters.
var ErrBackupCursor = errors.New("invalid backup cursor")

// BackupSnapshot is an immutable, point-in-time view of the keys in the
// database taken with BeginBackup. Writes that land on the live database
// after the snapshot begins are never visible to it, so paging through the
// snapshot is unaffected by concurrent updates: pages cannot duplicate or
// skip items and a backup interrupted after an arbitrary page can resume from
// the cursor handed back with that page.
//
// A snapshot is taken with a copy-on-write shadow tree and therefore does not
// block writers for longer than a single read-lock acquisition. The snapshot
// must be closed with Close once the backup is finished; closing it releases
// the shadow tree and invalidates every cursor that it produced.
type BackupSnapshot struct {
	mu     sync.RWMutex
	keys   *btree.BTree // shadow copy of db.keys, never mutated after creation
	prefix string       // key prefix covered by this backup; empty means all
	now    time.Time    // fixed timestamp used when serializing expiring items
	seed   uint64       // binds cursors to this exact snapshot
	closed bool         // set by Close
}

// BackupPage is one bounded slice of a snapshot backup.
//
// Items holds the key/value pairs of the page in stable, key-ascending order.
// Data holds the same items serialized in the same RESP format that Save
// emits; concatenating Data of every page reproduces the bytes a full Save
// would have produced for the snapshot prefix. NextCursor is the opaque,
// resumable cursor for the following page. Done reports that this page is the
// final page of the prefix and that no further pages exist.
type BackupPage struct {
	Items      []BackupKV
	Data       []byte
	NextCursor string
	Done       bool
}

// BackupKV is a single key/value pair as captured by a backup snapshot.
type BackupKV struct {
	Key   string
	Value string
}

// backupCursor is the decoded form of the opaque cursor string. Everything
// needed to deterministically re-derive a page is captured inside it; the
// caller treats the encoded form as an opaque token.
type backupCursor struct {
	seed     uint64 // snapshot the cursor belongs to
	prefix   string // prefix being backed up
	pageSize int    // page size in effect for the whole backup
	after    string // resume strictly after this key; empty means the start
}

// BeginBackup takes a point-in-time snapshot of the database for paginated
// backups. The prefix selects the key range that the backup covers; an empty
// prefix includes every key, matching the key set of a full Save. The
// snapshot is unaffected by later writes and deletes on the live database.
//
// Call Close on the returned snapshot when the backup is finished or
// abandoned.
func (db *DB) BeginBackup(prefix string) (*BackupSnapshot, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, ErrDatabaseClosed
	}
	var seedBytes [8]byte
	if _, err := rand.Read(seedBytes[:]); err != nil {
		return nil, err
	}
	return &BackupSnapshot{
		keys:   db.keys.Copy(),
		prefix: prefix,
		now:    time.Now(),
		seed:   binary.LittleEndian.Uint64(seedBytes[:]),
	}, nil
}

// Close releases the snapshot. Cursors issued by the snapshot stop working
// once it is closed. Closing an already closed snapshot is a no-op.
func (snap *BackupSnapshot) Close() error {
	if snap == nil {
		return nil
	}
	snap.mu.Lock()
	defer snap.mu.Unlock()
	snap.closed = true
	snap.keys = nil
	return nil
}

// FirstPage returns the first page of the backup. pageSize caps the number of
// items on the page and must not exceed 128; a zero or negative value selects
// the default of 128. The per-page scratch buffer never grows beyond 16KiB,
// so a page may contain fewer items than pageSize when the serialized records
// approach that limit.
func (snap *BackupSnapshot) FirstPage(pageSize int) (*BackupPage, error) {
	if err := snap.acquire(); err != nil {
		return nil, err
	}
	defer snap.mu.RUnlock()
	return snap.readPage(backupCursor{
		seed:     snap.seed,
		prefix:   snap.prefix,
		pageSize: normalizePageSize(pageSize),
	})
}

// NextPage decodes cursor and returns the page immediately following the one
// that produced it. Repeating a request with the same cursor, while the page
// size and prefix are unchanged, re-derives the exact same page: seeking
// resumes from the key embedded in the cursor and never rescans the keys of
// earlier pages. A cursor from a different snapshot or with different
// parameters returns ErrBackupCursor.
func (snap *BackupSnapshot) NextPage(cursor string, pageSize int) (*BackupPage, error) {
	if err := snap.acquire(); err != nil {
		return nil, err
	}
	defer snap.mu.RUnlock()
	cur, err := snap.decodeCursor(cursor)
	if err != nil {
		return nil, err
	}
	size := normalizePageSize(pageSize)
	if size != cur.pageSize {
		// The page size is part of the deterministic paging contract; a
		// change invalidates outstanding cursors.
		return nil, ErrBackupCursor
	}
	return snap.readPage(cur)
}

// acquire takes the snapshot read lock and rejects use after Close. The lock
// makes Close safe to run concurrently with page reads.
func (snap *BackupSnapshot) acquire() error {
	if snap == nil {
		return ErrDatabaseClosed
	}
	snap.mu.RLock()
	if snap.closed {
		snap.mu.RUnlock()
		return ErrDatabaseClosed
	}
	return nil
}

// readPage materializes one page starting immediately after cur.after.
// The method walks the immutable shadow tree with a seek-based iterator, so
// the cost of a page is proportional to the page plus one tree seek rather
// than to everything that preceded it.
func (snap *BackupSnapshot) readPage(cur backupCursor) (*BackupPage, error) {
	prefix := cur.prefix
	size := cur.pageSize
	items := make([]BackupKV, 0, size)
	buf := make([]byte, 0, backupMaxPageBuffer)
	iter := snap.keys.Iter()
	defer iter.Release()
	// Seek to the lower bound of the range this page must cover. On the
	// first page that lower bound is the prefix itself; on later pages it is
	// the cursor key, which is itself a prefix key and therefore already
	// inside the range.
	seekKey := cur.after
	if seekKey == "" {
		seekKey = prefix
	}
	if !iter.Seek(&dbItem{key: seekKey}) {
		// Nothing at or beyond the lower bound; the prefix is fully drained.
		return snap.finishPage(cur, items, buf, true)
	}
	// Seek is greater-or-equal. On a resumed page the pivot is the last key
	// emitted by the previous page, so advance to the first key strictly
	// greater than it; repeating a request with the same cursor then derives
	// the exact same page instead of replaying the last key.
	if cur.after != "" {
		for {
			dbi := iter.Item().(*dbItem)
			if dbi.key > cur.after {
				break
			}
			if !iter.Next() {
				return snap.finishPage(cur, items, buf, true)
			}
		}
	}
	// Prefix iteration is bounded by an exclusive upper bound computed once
	// from the prefix alone, so termination never depends on Len() or on how
	// many keys exist right now. Deleting the last matching key simply ends
	// the scan early.
	limit := prefixUpperBound(prefix)
	for {
		dbi := iter.Item().(*dbItem)
		// Keys before the prefix can only occur on the very first page,
		// whose seek pivot is the prefix itself with no exact match. Skip
		// them rather than treating them as the end of the range.
		if prefix != "" && !strings.HasPrefix(dbi.key, prefix) {
			if dbi.key < prefix {
				if !iter.Next() {
					return snap.finishPage(cur, items, buf, true)
				}
				continue
			}
			// The first key past the prefix ends the range.
			return snap.finishPage(cur, items, buf, true)
		}
		if limit != "" && dbi.key >= limit {
			return snap.finishPage(cur, items, buf, true)
		}
		record := dbi.writeSetTo(nil, snap.now)
		if len(items) > 0 &&
			(len(items) >= size || len(buf)+len(record) > backupMaxPageBuffer) {
			// The page is full. The current item belongs to the next page;
			// because the shadow tree is immutable it will still be there
			// when that page is read.
			return snap.finishPage(cur, items, buf, false)
		}
		items = append(items, BackupKV{Key: dbi.key, Value: dbi.val})
		buf = append(buf, record...)
		if !iter.Next() {
			// Walked off the end of the tree: this is the explicit final
			// page, regardless of the current live key count.
			return snap.finishPage(cur, items, buf, true)
		}
	}
}

// finishPage assembles the BackupPage for the items collected so far and
// encodes the cursor that resumes after the last emitted key. done indicates
// that no matching key remains after this page.
func (snap *BackupSnapshot) finishPage(cur backupCursor, items []BackupKV,
	buf []byte, done bool,
) (*BackupPage, error) {
	next := cur
	if n := len(items); n > 0 {
		next.after = items[n-1].Key
	}
	encoded, err := snap.encodeCursor(next)
	if err != nil {
		return nil, err
	}
	return &BackupPage{
		Items:      items,
		Data:       buf,
		NextCursor: encoded,
		Done:       done,
	}, nil
}

// encodeCursor serializes a cursor into an opaque, self-validating token.
// The layout is versioned and checksummed so a tampered or truncated token is
// rejected rather than misinterpreted as a key.
func (snap *BackupSnapshot) encodeCursor(cur backupCursor) (string, error) {
	var raw bytes.Buffer
	raw.WriteByte(backupCursorVersion)
	var head [8]byte
	binary.LittleEndian.PutUint64(head[:], cur.seed)
	raw.Write(head[:])
	writeCursorUint(&raw, uint64(cur.pageSize))
	writeCursorString(&raw, cur.prefix)
	writeCursorString(&raw, cur.after)
	sum := fnv.New64a()
	sum.Write(raw.Bytes())
	var tag [8]byte
	binary.LittleEndian.PutUint64(tag[:], sum.Sum64())
	raw.Write(tag[:])
	return base64.RawURLEncoding.EncodeToString(raw.Bytes()), nil
}

// decodeCursor reverses encodeCursor and validates every binding: checksum,
// version, snapshot ownership, and prefix. A cursor from another snapshot or
// backup run is rejected.
func (snap *BackupSnapshot) decodeCursor(token string) (backupCursor, error) {
	var cur backupCursor
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || len(raw) < 1+8+8 {
		return cur, ErrBackupCursor
	}
	// Split the payload from the trailing checksum.
	payload, tag := raw[:len(raw)-8], raw[len(raw)-8:]
	sum := fnv.New64a()
	sum.Write(payload)
	if binary.LittleEndian.Uint64(tag) != sum.Sum64() {
		return cur, ErrBackupCursor
	}
	if payload[0] != backupCursorVersion {
		return cur, ErrBackupCursor
	}
	r := bytes.NewReader(payload[1:])
	var ownerSeed [8]byte
	if _, err := io.ReadFull(r, ownerSeed[:]); err != nil {
		return cur, ErrBackupCursor
	}
	cur.seed = binary.LittleEndian.Uint64(ownerSeed[:])
	if cur.seed != snap.seed {
		return cur, ErrBackupCursor
	}
	pageSize, err := readCursorUint(r)
	if err != nil || pageSize == 0 || pageSize > backupMaxPageSize {
		return cur, ErrBackupCursor
	}
	cur.pageSize = int(pageSize)
	if cur.prefix, err = readCursorString(r); err != nil {
		return cur, ErrBackupCursor
	}
	if cur.after, err = readCursorString(r); err != nil {
		return cur, ErrBackupCursor
	}
	if r.Len() != 0 {
		// Trailing bytes mean a different cursor format.
		return cur, ErrBackupCursor
	}
	return cur, nil
}

func writeCursorUint(buf *bytes.Buffer, v uint64) {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], v)
	buf.Write(b[:])
}

func readCursorUint(r *bytes.Reader) (uint64, error) {
	var b [8]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(b[:]), nil
}

func writeCursorString(buf *bytes.Buffer, s string) {
	var b [4]byte
	binary.LittleEndian.PutUint32(b[:], uint32(len(s)))
	buf.Write(b[:])
	buf.WriteString(s)
}

func readCursorString(r *bytes.Reader) (string, error) {
	var b [4]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return "", err
	}
	n := binary.LittleEndian.Uint32(b[:])
	if uint64(n) > uint64(r.Len()) {
		return "", ErrBackupCursor
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", err
	}
	return string(buf), nil
}

// normalizePageSize clamps the requested page size into the supported
// [1, 128] range.
func normalizePageSize(pageSize int) int {
	if pageSize <= 0 {
		return backupDefaultPageSize
	}
	if pageSize > backupMaxPageSize {
		return backupMaxPageSize
	}
	return pageSize
}

// prefixUpperBound returns the smallest key that is strictly greater than
// every key with the given prefix. An empty prefix has no upper bound. The
// bound is derived from the prefix alone, never from the current dataset, so
// it stays valid while keys are inserted and deleted.
func prefixUpperBound(prefix string) string {
	if prefix == "" {
		return ""
	}
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] != 0xff {
			b[i]++
			return string(b[:i+1])
		}
	}
	// The prefix is all 0xff bytes; no key can be strictly greater while
	// still sharing it, so there is no representable upper bound. The
	// HasPrefix check in readPage still terminates the scan.
	return ""
}
