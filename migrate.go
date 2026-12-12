package buntdb

import (
	"errors"
	"fmt"
	"strings"

	"github.com/tidwall/rtred"
)

// ErrInvalidIndexPath is returned by a transactional index migration when a
// JSON path supplied through IndexMigration.JSONPath is not a valid gjson
// style path. The migration is rejected before any index is published.
var ErrInvalidIndexPath = errors.New("invalid index path")

// IndexMigration describes the desired definition of one index as part of a
// transactional multi-index migration performed with DB.MigrateIndexes or
// Tx.MigrateIndexes.
//
// A migration is a single all-or-nothing operation: every candidate index is
// built from the same consistent view of the key tree and only published to
// db.idxs after every definition has been validated and every candidate has
// been rebuilt successfully. If any definition is illegal or any rebuild
// fails, the migration returns an error, the live index generation is left
// untouched, and the whole migration can be retried with corrected
// definitions without leaving duplicate indexes behind.
//
// Exactly one ordering must be provided:
//
//   - Less for an ordered b-tree index (use NewIndexMigration or compose
//     several comparators with the variadic constructor),
//   - Rect for a spatial r-tree index (use NewSpatialIndexMigration), or
//   - JSONPath for a convenience JSON ordered index (use
//     NewJSONIndexMigration when the path should be validated up front).
type IndexMigration struct {
	// Name is the index name. It must be non-empty and unique within a
	// single migration. An empty name is reserved for the main "keys" tree.
	Name string

	// Pattern is the key pattern, using the same '*' and '?' matching as
	// CreateIndex. Only keys matching the pattern are populated.
	Pattern string

	// Options carries optional index options. A nil value uses the defaults.
	Options *IndexOptions

	// Less orders an ordered index. It may be a compound comparator produced
	// by NewIndexMigration with several less functions.
	Less func(a, b string) bool

	// Rect converts an indexed value into a rectangle for a spatial index.
	Rect func(item string) (min, max []float64)

	// JSONPath, when non-empty, builds an ordered JSON index using
	// IndexJSON (case-insensitive string comparison) or
	// IndexJSONCaseSensitive when JSONCaseSensitive is true. The path is
	// validated before the migration starts.
	JSONPath string

	// JSONCaseSensitive selects IndexJSONCaseSensitive instead of IndexJSON
	// for a JSONPath index.
	JSONCaseSensitive bool
}

// NewIndexMigration returns an ordered IndexMigration. The optional less
// functions behave exactly like the variadic arguments of CreateIndex: with
// zero functions the index keeps the natural key order through the b-tree
// fallback, with one function it uses that comparator, and with several
// functions they are composed into a compound ordering.
func NewIndexMigration(name, pattern string,
	less ...func(a, b string) bool) IndexMigration {
	return IndexMigration{
		Name:    name,
		Pattern: pattern,
		Less:    composeLessFunctions(less),
	}
}

// NewIndexMigrationOptions is like NewIndexMigration but attaches options.
func NewIndexMigrationOptions(name, pattern string, opts *IndexOptions,
	less ...func(a, b string) bool) IndexMigration {
	return IndexMigration{
		Name:    name,
		Pattern: pattern,
		Options: opts,
		Less:    composeLessFunctions(less),
	}
}

// NewSpatialIndexMigration returns a spatial IndexMigration backed by an
// r-tree, using the provided rect function exactly like
// CreateSpatialIndex.
func NewSpatialIndexMigration(name, pattern string,
	rect func(item string) (min, max []float64)) IndexMigration {
	return IndexMigration{
		Name:    name,
		Pattern: pattern,
		Rect:    rect,
	}
}

// NewJSONIndexMigration returns an ordered IndexMigration backed by
// IndexJSON(path). The path is validated immediately so that an illegal path
// is reported at plan construction time; the same validation is repeated by
// MigrateIndexes for specs assembled as struct literals.
func NewJSONIndexMigration(name, pattern, path string) (IndexMigration, error) {
	if err := ValidateJSONPath(path); err != nil {
		return IndexMigration{}, err
	}
	return IndexMigration{
		Name:     name,
		Pattern:  pattern,
		JSONPath: path,
	}, nil
}

// composeLessFunctions replicates the compound less generation used by
// Tx.createIndex. A nil result means "no explicit comparator", in which case
// the index b-tree falls back to the dbItem key ordering.
func composeLessFunctions(lessers []func(a, b string) bool) func(a, b string) bool {
	switch len(lessers) {
	case 0:
		return nil
	case 1:
		return lessers[0]
	default:
		return func(a, b string) bool {
			for i := 0; i < len(lessers)-1; i++ {
				if lessers[i](a, b) {
					return true
				}
				if lessers[i](b, a) {
					return false
				}
			}
			return lessers[len(lessers)-1](a, b)
		}
	}
}

// ValidateJSONPath checks the small, deterministic subset of gjson path
// syntax used by JSON indexes. gjson itself treats almost every string as a
// lenient path and never reports a bad path, so migration plans opt into
// explicit validation to keep an illegal definition from silently producing
// an empty or mis-ordered generation.
//
// Accepted paths are dot-separated field/array segments, including numeric
// indices ("items.0.name"), the gjson array marker ("friends.#.first"),
// and ordinary JSON field names. Empty segments ("a..b"), leading or
// trailing dots, unmatched brackets, and control characters are rejected.
func ValidateJSONPath(path string) error {
	if path == "" {
		return fmt.Errorf("%w: empty path", ErrInvalidIndexPath)
	}
	if strings.ContainsAny(path, "\x00\r\n\t") {
		return fmt.Errorf("%w: %q contains control characters", ErrInvalidIndexPath, path)
	}
	if strings.HasPrefix(path, ".") || strings.HasSuffix(path, ".") {
		return fmt.Errorf("%w: %q has an empty segment", ErrInvalidIndexPath, path)
	}
	if strings.Contains(path, "..") {
		return fmt.Errorf("%w: %q has an empty segment", ErrInvalidIndexPath, path)
	}
	// Brackets must be balanced and only used as a closed [ ... ] segment.
	depth := 0
	for _, r := range path {
		switch r {
		case '[':
			depth++
			if depth > 1 {
				return fmt.Errorf("%w: %q has nested brackets", ErrInvalidIndexPath, path)
			}
		case ']':
			depth--
			if depth < 0 {
				return fmt.Errorf("%w: %q has an unmatched bracket", ErrInvalidIndexPath, path)
			}
		}
	}
	if depth != 0 {
		return fmt.Errorf("%w: %q has an unmatched bracket", ErrInvalidIndexPath, path)
	}
	return nil
}

// resolveMigrationDefinition normalizes one migration spec into the concrete
// comparator/rect/options used to build its candidate index.
func (m IndexMigration) resolve() (less func(a, b string) bool,
	rect func(item string) (min, max []float64), sopts IndexOptions, err error) {
	if m.Options != nil {
		sopts = *m.Options
	}
	switch {
	case m.JSONPath != "":
		if m.Less != nil || m.Rect != nil {
			return nil, nil, sopts, fmt.Errorf(
				"%w: index %q cannot combine JSONPath with Less or Rect",
				ErrInvalidOperation, m.Name)
		}
		if err := ValidateJSONPath(m.JSONPath); err != nil {
			return nil, nil, sopts, fmt.Errorf("index %q: %w", m.Name, err)
		}
		if m.JSONCaseSensitive {
			less = IndexJSONCaseSensitive(m.JSONPath)
		} else {
			less = IndexJSON(m.JSONPath)
		}
	case m.Rect != nil:
		if m.Less != nil {
			return nil, nil, sopts, fmt.Errorf(
				"%w: index %q cannot combine Less and Rect",
				ErrInvalidOperation, m.Name)
		}
		rect = m.Rect
	case m.Less != nil:
		less = m.Less
	default:
		return nil, nil, sopts, fmt.Errorf(
			"%w: index %q requires a Less, Rect, or JSONPath definition",
			ErrInvalidOperation, m.Name)
	}
	if sopts.CaseInsensitiveKeyMatching {
		// Match the normalization performed by Tx.createIndex.
		m.Pattern = strings.ToLower(m.Pattern)
	}
	return less, rect, sopts, nil
}

// buildCandidate constructs a detached index with empty trees and fully
// populates it from the current key tree. The candidate is never inserted
// into db.idxs, so concurrent readers (and any cursor holding an old index
// handle) keep observing the previous generation until the atomic publish.
//
// A panic from a user supplied comparator or rect function during rebuild is
// converted into an error so that a broken definition aborts the migration
// instead of crashing the process.
func (m IndexMigration) buildCandidate(db *DB) (idx *index, err error) {
	less, rect, sopts, err := m.resolve()
	if err != nil {
		return nil, err
	}
	pattern := m.Pattern
	if sopts.CaseInsensitiveKeyMatching {
		pattern = strings.ToLower(pattern)
	}
	idx = &index{
		name:    m.Name,
		pattern: pattern,
		less:    less,
		rect:    rect,
		db:      db,
		opts:    sopts,
	}
	if idx.less != nil {
		idx.btr = btreeNew(lessCtx(idx))
	}
	if idx.rect != nil {
		idx.rtr = rtred.New(idx)
	}
	defer func() {
		if r := recover(); r != nil {
			idx = nil
			err = fmt.Errorf("%w: index %q rebuild panicked: %v",
				ErrInvalidOperation, m.Name, r)
		}
	}()
	idx.rebuild()
	return idx, nil
}

// MigrateIndexes applies a set of index definitions as one transactional
// migration. It is the DB-level wrapper around Tx.MigrateIndexes and runs the
// whole plan inside a single read/write transaction: either every new index
// is built and published together, or the database keeps serving the exact
// previous index generation.
//
// The migration is atomic with respect to the lock model: candidate indexes
// are built outside db.idxs while the write transaction holds the database
// write lock, and the live map entries are only replaced after every
// candidate is complete. Read-only transactions that started before the
// switch keep using the old index objects (which are never mutated in
// place); transactions begun after Commit see the complete new generation.
// There is no point at which a query can observe a mix of old and new
// definitions.
//
// If any definition is invalid (empty or duplicate name within the plan,
// missing ordering, illegal JSON path) or any candidate rebuild fails, the
// returned error is non-nil and all pre-existing indexes and data remain
// unchanged. Correct the definitions and call MigrateIndexes again; the
// retry registers exactly one index per name and never leaves duplicates.
//
// Indexes whose names are not part of the migration are left untouched. A
// name present in the plan replaces the previous definition of that name as
// part of the same atomic switch.
func (db *DB) MigrateIndexes(migrations ...IndexMigration) error {
	return db.Update(func(tx *Tx) error {
		return tx.MigrateIndexes(migrations...)
	})
}

// MigrateIndexes is the transactional form of DB.MigrateIndexes. It must be
// called on a writable transaction and must not run while an iterator is
// active. Calling it inside db.Update groups the index migration with any
// key/value writes performed earlier in the same transaction: all of them
// commit or roll back together.
func (tx *Tx) MigrateIndexes(migrations ...IndexMigration) error {
	if tx.db == nil {
		return ErrTxClosed
	} else if !tx.writable {
		return ErrTxNotWritable
	} else if tx.wc.itercount > 0 {
		return ErrTxIterating
	}
	if len(migrations) == 0 {
		return nil
	}
	db := tx.db

	// Pass 1: validate the whole plan and resolve every definition before
	// building anything. Names must be non-empty and unique within the
	// batch so that a malformed plan can never publish a partial generation.
	names := make(map[string]struct{}, len(migrations))
	prepared := make([]*index, 0, len(migrations))
	for i := range migrations {
		m := migrations[i]
		if m.Name == "" {
			// The empty name is reserved for the main "keys" tree; mirror
			// Tx.createIndex's rejection.
			return fmt.Errorf("%w: cannot migrate an index with an empty name",
				ErrIndexExists)
		}
		if _, ok := names[m.Name]; ok {
			return fmt.Errorf("%w: duplicate index name %q in migration plan",
				ErrIndexExists, m.Name)
		}
		names[m.Name] = struct{}{}

		// Resolve once here so definition errors (bad path, ambiguous
		// ordering) surface before any candidate tree is allocated.
		if _, _, _, err := m.resolve(); err != nil {
			return err
		}
	}

	// Pass 2: build every candidate from the stable key tree. Because this
	// writable transaction already holds db.mu.Lock, no other transaction can
	// modify the keys while the candidates are populated. Candidates are
	// detached and discarded on any failure.
	for i := range migrations {
		cand, err := migrations[i].buildCandidate(db)
		if err != nil {
			return err
		}
		prepared = append(prepared, cand)
	}

	// Pass 3: publish the complete generation. Register the previous
	// definition with the transaction rollback context first, using the same
	// convention as Tx.DropIndex/Tx.createIndex, so that an outer rollback
	// or a Commit-time disk failure restores and rebuilds the old generation.
	// Map assignment cannot fail, and the write lock excludes every other
	// transaction, so the per-name switch is observed as one atomic change.
	for _, cand := range prepared {
		name := cand.name
		if tx.wc.rbkeys == nil {
			if _, registered := tx.wc.rollbackIndexes[name]; !registered {
				if old, exists := db.idxs[name]; exists {
					// Non-nil marker: rollback restores this clear copy and
					// rebuilds it from the restored key tree. The original
					// old index object stays untouched for any cursor or
					// snapshot reader still referencing it.
					tx.wc.rollbackIndexes[name] = old.clearCopy()
				} else {
					// Nil marker: the name did not exist before and must be
					// removed on rollback.
					tx.wc.rollbackIndexes[name] = nil
				}
			}
		}
		db.idxs[name] = cand
	}
	return nil
}
