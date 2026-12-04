package tablet

import "github.com/tusharshrivastava62/bigtable-go/internal/cell"

// mark records the newest deletion seen at some level of a row.
type mark struct {
	ts int64
	ok bool
}

func (m *mark) add(ts int64) {
	if !m.ok || ts > m.ts {
		m.ts, m.ok = ts, true
	}
}

func (m mark) covers(ts int64) bool { return m.ok && ts <= m.ts }

// visibility decides which entries of a key-ordered stream are live. Reads and
// compactions both use it, so they agree on what a deletion means.
//
// Keys arrive in encoded order: within a row, row deletions first (empty
// family), then each family's deletion entries and columns in order, and
// within a column newest first. So by the time a cell at timestamp t is seen,
// every deletion with a timestamp >= t that could hide it has already been
// observed, and one pass with a few counters is enough.
type visibility struct {
	policies func(family string) FamilyPolicy
	now      int64 // microseconds, for age-based collection

	haveRow, haveFam, haveCol bool
	row, fam, qual            string
	rowDel, famDel, colDel    mark
	versions                  int
	policy                    FamilyPolicy
}

// observe feeds the next key. It reports whether the key is a live value: a Put
// that no deletion covers and that the family's garbage-collection policy keeps.
// Deletion entries always report false; callers that preserve them check the
// key's kind themselves.
func (v *visibility) observe(k cell.Key) bool {
	if !v.haveRow || k.Row != v.row {
		v.row, v.haveRow = k.Row, true
		v.haveFam, v.haveCol = false, false
		v.rowDel = mark{}
	}
	if k.Kind == cell.KindDeleteRow {
		v.rowDel.add(k.Timestamp)
		return false
	}
	if !v.haveFam || k.Family != v.fam {
		v.fam, v.haveFam = k.Family, true
		v.haveCol = false
		v.famDel = mark{}
		v.policy = v.policies(k.Family)
	}
	if k.Kind == cell.KindDeleteFamily {
		v.famDel.add(k.Timestamp)
		return false
	}
	if !v.haveCol || k.Qualifier != v.qual {
		v.qual, v.haveCol = k.Qualifier, true
		v.colDel = mark{}
		v.versions = 0
	}
	if k.Kind == cell.KindDeleteColumn {
		v.colDel.add(k.Timestamp)
		return false
	}
	// The record of an applied mutation is not user data and a row deletion does
	// not touch it: if it did, a client whose acknowledgement was lost could
	// retry after someone deleted the row, and its write would be applied again.
	rowDeleted := k.Family != InternalFamily && v.rowDel.covers(k.Timestamp)
	if rowDeleted || v.famDel.covers(k.Timestamp) || v.colDel.covers(k.Timestamp) {
		return false
	}
	if v.policy.MaxAge > 0 && k.Timestamp < v.now-v.policy.MaxAge.Microseconds() {
		return false
	}
	if v.policy.MaxVersions > 0 && v.versions >= v.policy.MaxVersions {
		return false
	}
	v.versions++
	return true
}
