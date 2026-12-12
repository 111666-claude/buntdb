package buntdb

import (
	"encoding/binary"
	"errors"
)

// cursorBinaryVersion is the first byte of every serialized Cursor. It allows
// future format changes to be detected instead of being misread.
const cursorBinaryVersion = 1

// KV is a single key/value pair returned by a cursor page read.
type KV struct {
	Key   string
	Value string
}

// PageOptions selects an ordered range for cursor based pagination. The
// inclusivity of the bounds follows the established Ascend/Descend family of
// scans, so a paginated read returns exactly the same items as the matching
// single range query:
//
//   - GreaterOrEqual is the lower bound. It is inclusive while ascending and
//     exclusive while descending. An empty string means that no lower bound is
//     applied.
//   - LessThan is the upper bound. It is exclusive while ascending and
//     inclusive while descending. An empty string means that no upper bound is
//     applied.
//
// When Descend is false the page walks the range in ascending order, when it
// is true the same range is walked in descending order.
//
// An empty Index selects the primary key tree; otherwise the named index is
// used and results are ordered by the index less function with the key acting
// as the absolute tie breaker.
type PageOptions struct {
	Index          string
	GreaterOrEqual string
	LessThan       string
	Descend        bool
}

// Cursor is an opaque, serializable position in an ordered range. A Cursor
// only ever moves forward through the range it was created for. It records the
// last delivered item rather than an array offset, so inserting or deleting
// items before the cursor between page reads can neither replay already read
// items nor skip unread ones.
//
// The zero value Cursor starts a new range read. A Cursor obtained from one
// PageOptions configuration may only be resumed with an identical
// configuration; mixing configurations returns ErrInvalidOperation.
//
// Cursor values are safe to marshal on one process and unmarshal on another,
// and contain no pointers into any key/value container.
type Cursor struct {
	index   string
	gte     string
	lt      string
	descend bool
	started bool
	lastKey string
	lastVal string
	hasLast bool
}

// MarshalBinary serializes the cursor into a self contained byte slice that
// can be stored or transported to another process. The zero cursor round
// trips through MarshalBinary and UnmarshalBinary and still starts a new range
// read.
func (c Cursor) MarshalBinary() ([]byte, error) {
	// version(1) flags(1) index gte lt lastKey lastVal, each string encoded
	// as a uvarint length followed by its raw bytes.
	b := make([]byte, 0, 2)
	b = append(b, cursorBinaryVersion)
	var flags byte
	if c.descend {
		flags |= 1 << 0
	}
	if c.started {
		flags |= 1 << 1
	}
	if c.hasLast {
		flags |= 1 << 2
	}
	b = append(b, flags)
	b = appendCursorString(b, c.index)
	b = appendCursorString(b, c.gte)
	b = appendCursorString(b, c.lt)
	b = appendCursorString(b, c.lastKey)
	b = appendCursorString(b, c.lastVal)
	return b, nil
}

// UnmarshalBinary restores a cursor previously produced by MarshalBinary.
func (c *Cursor) UnmarshalBinary(data []byte) error {
	if len(data) < 2 {
		return errors.New("buntdb: invalid cursor data")
	}
	if data[0] != cursorBinaryVersion {
		return errors.New("buntdb: unsupported cursor version")
	}
	flags := data[1]
	rest := data[2:]
	nc := Cursor{
		descend: flags&(1<<0) != 0,
		started: flags&(1<<1) != 0,
		hasLast: flags&(1<<2) != 0,
	}
	var ok bool
	if nc.index, rest, ok = takeCursorString(rest); !ok {
		return errors.New("buntdb: invalid cursor data")
	}
	if nc.gte, rest, ok = takeCursorString(rest); !ok {
		return errors.New("buntdb: invalid cursor data")
	}
	if nc.lt, rest, ok = takeCursorString(rest); !ok {
		return errors.New("buntdb: invalid cursor data")
	}
	if nc.lastKey, rest, ok = takeCursorString(rest); !ok {
		return errors.New("buntdb: invalid cursor data")
	}
	if nc.lastVal, rest, ok = takeCursorString(rest); !ok {
		return errors.New("buntdb: invalid cursor data")
	}
	if len(rest) != 0 {
		return errors.New("buntdb: invalid cursor data")
	}
	if nc.hasLast && !nc.started {
		return errors.New("buntdb: invalid cursor data")
	}
	*c = nc
	return nil
}

func appendCursorString(b []byte, s string) []byte {
	var n [binary.MaxVarintLen64]byte
	k := binary.PutUvarint(n[:], uint64(len(s)))
	b = append(b, n[:k]...)
	b = append(b, s...)
	return b
}

func takeCursorString(b []byte) (string, []byte, bool) {
	n, k := binary.Uvarint(b)
	if k <= 0 || uint64(k)+n > uint64(len(b)) {
		return "", nil, false
	}
	s := string(b[k : uint64(k)+n])
	return s, b[uint64(k)+n:], true
}

// ReadPage reads up to pageSize items from the ordered range described by opts
// and resumes after the position recorded in cursor. Pass the zero Cursor to
// start a new read; pass the Cursor returned by the previous call to read the
// next page.
//
// The returned items are ordered exactly as a single Ascend/AscendRange or
// Descend/DescendRange scan over the same range would order them: the same
// b-tree entry points, limit items and expired item filtering are used. The
// returned Cursor only advances: it carries the full (value, key) identity of
// the last delivered item rather than an array offset, so concurrent inserts
// and deletes before the cursor do not cause duplicates or gaps.
//
// A zero or negative pageSize returns ErrInvalidOperation without touching
// the cursor; callers must request at least one item. When the cursor has
// already moved past the final item in the range, ReadPage returns an empty
// non-nil KV slice and the same cursor; callers detect the end of the range
// by an empty page. A nil item slice is never returned on success.
//
// The cursor is only valid for an identical PageOptions. Resuming a cursor
// with different options returns ErrInvalidOperation and leaves the cursor
// untouched. ReadPage is a read only operation and may be used inside a
// read-only transaction.
func (tx *Tx) ReadPage(opts PageOptions, pageSize int, cursor Cursor) (
	items []KV, next Cursor, err error,
) {
	if tx.db == nil {
		return nil, Cursor{}, ErrTxClosed
	}
	if pageSize <= 0 {
		return nil, Cursor{}, ErrInvalidOperation
	}
	if cursor.started {
		// A cursor can only be resumed inside the exact range it was created
		// for. Otherwise its position has no meaning relative to the scan.
		if cursor.index != opts.Index ||
			cursor.gte != opts.GreaterOrEqual ||
			cursor.lt != opts.LessThan ||
			cursor.descend != opts.Descend {
			return nil, Cursor{}, ErrInvalidOperation
		}
	}
	tr := tx.db.keys
	if opts.Index != "" {
		idx := tx.db.idxs[opts.Index]
		if idx == nil {
			return nil, Cursor{}, ErrNotFound
		}
		if idx.btr == nil {
			// The index exists but has no ordered b-tree (for example a
			// spatial index). There is nothing to page through.
			return []KV{}, cursor, nil
		}
		tr = idx.btr
	}

	if tx.wc != nil {
		tx.wc.itercount++
		defer func() {
			tx.wc.itercount--
		}()
	}

	next = cursor
	next.index = opts.Index
	next.gte = opts.GreaterOrEqual
	next.lt = opts.LessThan
	next.descend = opts.Descend
	next.started = true

	gt := opts.GreaterOrEqual != ""
	lt := opts.LessThan != ""

	// Build the walk start and stop limit items exactly as scan does. The key
	// tree orders by key; an index tree orders by value and marks descending
	// limit items keyless so the whole value group of a bound is entered. The
	// two directions put the bounds on opposite items:
	//   - ascending starts at the inclusive lower bound, stops at the
	//     exclusive upper bound;
	//   - descending starts at the inclusive upper bound, stops at the
	//     exclusive lower bound.
	// An unset bound is left nil so it contributes neither a pivot nor a
	// filter, matching the single sided scans.
	var startItem, stopItem *dbItem
	lower := newBoundItem(opts.Index, opts.GreaterOrEqual, opts.Descend && gt)
	upper := newBoundItem(opts.Index, opts.LessThan, opts.Descend && lt)
	if opts.Descend {
		startItem, stopItem = upper, lower
	} else {
		startItem, stopItem = lower, upper
	}
	// Only one end needs an explicit filter: the end the walk does not start
	// at. Ascending stops on the upper bound, descending on the lower bound.
	hasStop := lt
	if opts.Descend {
		hasStop = gt
	}

	// A resumed cursor starts strictly after the last delivered item. The
	// anchor carries its full (value, key) identity, so it matches one concrete
	// tree item under either ordering; an updated, inserted or deleted neighbor
	// cannot shift the position.
	var resume *dbItem
	if cursor.hasLast {
		resume = &dbItem{key: cursor.lastKey, val: cursor.lastVal}
	}

	// inStopRange mirrors the single side predicate of the btree scan wrappers:
	// ascending items must be strictly below the upper bound, descending items
	// must be strictly past the lower bound. The comparisons reuse the limit
	// items above, so keyless index bounds stay value based.
	inStopRange := func(dbi *dbItem) bool {
		if !hasStop {
			return true
		}
		if opts.Descend {
			// bGT: item strictly greater than the exclusive lower bound.
			return tr.Less(stopItem, dbi)
		}
		// bLT: item strictly less than the exclusive upper bound.
		return tr.Less(dbi, stopItem)
	}

	items = make([]KV, 0, pageSize)
	visit := func(item interface{}) bool {
		dbi := item.(*dbItem)
		if !inStopRange(dbi) {
			// The start pivot bounds one end of the walk; stop as soon as the
			// other end is reached instead of scanning the remainder of the tree.
			return false
		}
		if resume != nil && dbi.key == resume.key {
			// Skip the previously delivered anchor; everything after it is new.
			return true
		}
		if dbi.expired() {
			return true
		}
		items = append(items, KV{Key: dbi.key, Value: dbi.val})
		next.hasLast = true
		next.lastKey = dbi.key
		next.lastVal = dbi.val
		return len(items) < pageSize
	}

	// Choose the walk start pivot. A resumed anchor always wins: it is a
	// concrete item that was inside the range when it was delivered, so it lies
	// on the walk side of both bounds and starting there makes every page begin
	// strictly after the previous one. On the first read the start bound is
	// used, and a nil pivot walks the whole tree, matching the unconstrained
	// scans.
	var pivot interface{}
	switch {
	case resume != nil:
		pivot = resume
	case startItem != nil:
		pivot = startItem
	}
	if opts.Descend {
		tr.Descend(pivot, visit)
	} else {
		tr.Ascend(pivot, visit)
	}
	return items, next, nil
}

// newBoundItem builds a limit item for one range bound, returning nil for an
// empty (unset) bound. The key tree orders by key; an index tree orders by
// value. Index items used on a descending walk are keyless so the seek enters
// the whole value group of the bound, exactly as scan constructs them.
func newBoundItem(index, bound string, keyless bool) *dbItem {
	if bound == "" {
		return nil
	}
	if index == "" {
		return &dbItem{key: bound}
	}
	return &dbItem{val: bound, keyless: keyless}
}
