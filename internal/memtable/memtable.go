// Package memtable implements the in-memory write buffer of a tablet
// (Section 5.3). Recently committed updates live in a sorted memtable; older
// ones live in SSTables. When the memtable grows past a threshold it is frozen
// and written out as an SSTable by a minor compaction (Section 5.4).
//
// Concurrency follows Section 6, "Exploiting immutability": the only mutable
// data structure read and written at the same time is the memtable, and to
// keep reads from contending with writes each memtable row is copy-on-write.
// A row is an immutable sorted slice of cells behind an atomic pointer. A
// write builds a new slice containing the whole mutation and swaps it in, so a
// reader sees all of a row mutation or none of it, which is what makes
// single-row operations atomic. Readers take no locks.
//
// Rows are held in a skip list. It is insert-only: deletions are tombstone
// cells, so rows are never unlinked, which keeps lock-free readers simple.
package memtable

import (
	"bytes"
	"errors"
	"math/bits"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
)

const (
	maxHeight = 12
	// Each level is kept with probability 1/4.
	branching = 4
	// rowOverhead approximates the memory cost of a skip-list node, counted
	// toward ApproximateSize.
	rowOverhead = 96
)

// ErrFrozen is returned by Apply after Freeze.
var ErrFrozen = errors.New("memtable: frozen")

type entry struct {
	key   []byte // encoded cell.Key
	value []byte
}

// rowData is immutable once published.
type rowData struct {
	entries []entry // sorted by key, never empty
}

type node struct {
	rowEnc []byte // encoded row prefix, the skip-list key
	data   atomic.Pointer[rowData]
	next   []atomic.Pointer[node]
}

// Memtable is a sorted in-memory map of cells. Apply calls are serialized
// internally; any number of iterators may run concurrently with them.
type Memtable struct {
	mu     sync.Mutex // serializes writers
	head   *node
	height atomic.Int32
	rng    uint64
	frozen atomic.Bool
	size   atomic.Int64
	cells  atomic.Int64
}

// New returns an empty memtable.
func New() *Memtable {
	m := &Memtable{
		head: &node{next: make([]atomic.Pointer[node], maxHeight)},
		rng:  0x9E3779B97F4A7C15,
	}
	m.height.Store(1)
	return m
}

func (m *Memtable) randomHeight() int {
	h := 1
	for h < maxHeight {
		// xorshift64
		m.rng ^= m.rng << 13
		m.rng ^= m.rng >> 7
		m.rng ^= m.rng << 17
		if bits.OnesCount64(m.rng&3) == 2 { // probability 1/4
			h++
		} else {
			break
		}
	}
	return h
}

// findGE returns the first node whose row prefix is >= key, and the node just
// before it at level 0 (the head if there is none). preds, if non-nil, is
// filled with the predecessor at every level for insertion.
//
// The node returned is the one the search compared against key at level 0, not
// a fresh read of prev's successor: a writer may link a new row after prev while
// the search is running, and that row can sort below key.
func (m *Memtable) findGE(key []byte, preds *[maxHeight]*node) (n, prev *node) {
	x := m.head
	for lvl := int(m.height.Load()) - 1; lvl >= 0; lvl-- {
		for {
			nx := x.next[lvl].Load()
			if nx == nil || bytes.Compare(nx.rowEnc, key) >= 0 {
				n = nx
				break
			}
			x = nx
		}
		if preds != nil {
			preds[lvl] = x
		}
	}
	return n, x
}

// Apply atomically applies cells to one row. Every cell's key must belong to
// row. If two cells share a key, the later one wins. A cell that replaces an
// existing key with the same row, column, timestamp and kind overwrites it.
func (m *Memtable) Apply(row string, cells []cell.Cell) error {
	if len(cells) == 0 {
		return nil
	}
	batch := make([]entry, 0, len(cells))
	var added int64
	for _, c := range cells {
		if c.Key.Row != row {
			return errors.New("memtable: cell does not belong to the row being written")
		}
		if err := c.Key.Validate(); err != nil {
			return err
		}
		k := c.Key.Encode()
		v := append([]byte(nil), c.Value...)
		batch = append(batch, entry{key: k, value: v})
		added += int64(len(k) + len(v))
	}
	sort.SliceStable(batch, func(i, j int) bool { return bytes.Compare(batch[i].key, batch[j].key) < 0 })
	batch = dedupeKeepLast(batch)
	rowEnc := cell.RowPrefix(row)

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.frozen.Load() {
		return ErrFrozen
	}

	var preds [maxHeight]*node
	n, _ := m.findGE(rowEnc, &preds)
	if n != nil && bytes.Equal(n.rowEnc, rowEnc) {
		old := n.data.Load()
		n.data.Store(&rowData{entries: mergeEntries(old.entries, batch)})
	} else {
		h := m.randomHeight()
		nn := &node{rowEnc: rowEnc, next: make([]atomic.Pointer[node], h)}
		nn.data.Store(&rowData{entries: batch})
		cur := int(m.height.Load())
		for lvl := cur; lvl < h; lvl++ {
			preds[lvl] = m.head
		}
		// Link bottom-up after the node's own pointers are set, so a reader
		// that finds it can always continue from it.
		for lvl := 0; lvl < h; lvl++ {
			nn.next[lvl].Store(preds[lvl].next[lvl].Load())
			preds[lvl].next[lvl].Store(nn)
		}
		if h > cur {
			m.height.Store(int32(h))
		}
		added += rowOverhead + int64(len(rowEnc))
	}
	m.size.Add(added)
	m.cells.Add(int64(len(batch)))
	return nil
}

func dedupeKeepLast(b []entry) []entry {
	out := b[:0]
	for i := range b {
		if i+1 < len(b) && bytes.Equal(b[i].key, b[i+1].key) {
			continue
		}
		out = append(out, b[i])
	}
	return out
}

// mergeEntries merges two sorted slices into a new one; on equal keys the
// entry from b (the newer write) wins.
func mergeEntries(a, b []entry) []entry {
	out := make([]entry, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch c := bytes.Compare(a[i].key, b[j].key); {
		case c < 0:
			out = append(out, a[i])
			i++
		case c > 0:
			out = append(out, b[j])
			j++
		default:
			out = append(out, b[j])
			i++
			j++
		}
	}
	out = append(out, a[i:]...)
	return append(out, b[j:]...)
}

// Freeze makes the memtable read-only. A minor compaction freezes the
// memtable, starts a new one for incoming writes and writes the frozen one out
// as an SSTable (Section 5.4).
func (m *Memtable) Freeze() {
	m.mu.Lock()
	m.frozen.Store(true)
	m.mu.Unlock()
}

// Frozen reports whether Freeze has been called.
func (m *Memtable) Frozen() bool { return m.frozen.Load() }

// ApproximateSize returns the bytes of keys, values and row overhead added so
// far. Overwrites count as additions, so it never underestimates.
func (m *Memtable) ApproximateSize() int64 { return m.size.Load() }

// Len returns the number of cells written, counting overwrites.
func (m *Memtable) Len() int64 { return m.cells.Load() }

// Empty reports whether nothing has been written.
func (m *Memtable) Empty() bool { return m.head.next[0].Load() == nil }

// Iterator implements cell.Iterator. Each row is read from one atomic
// snapshot, so the cells of a row are always consistent with each other. An
// iterator does not provide a snapshot across rows: Bigtable only promises
// atomicity within a row (Section 3).
type Iterator struct {
	m       *Memtable
	n       *node
	entries []entry
	i       int
}

var _ cell.Iterator = (*Iterator)(nil)

// NewIterator returns an iterator; call Seek before use.
func (m *Memtable) NewIterator() *Iterator { return &Iterator{m: m} }

func (it *Iterator) loadRow(n *node, i int) {
	it.n = n
	if n == nil {
		it.entries, it.i = nil, 0
		return
	}
	it.entries, it.i = n.data.Load().entries, i
}

func (it *Iterator) Seek(key []byte) {
	if key == nil {
		it.loadRow(it.m.head.next[0].Load(), 0)
		return
	}
	n, prev := it.m.findGE(key, nil)
	// key may point inside the row of prev (for example a full cell key), in
	// which case the answer is in that row.
	if prev != it.m.head && bytes.HasPrefix(key, prev.rowEnc) {
		es := prev.data.Load().entries
		if i := sort.Search(len(es), func(i int) bool { return bytes.Compare(es[i].key, key) >= 0 }); i < len(es) {
			it.n, it.entries, it.i = prev, es, i
			return
		}
	}
	it.loadRow(n, 0)
}

func (it *Iterator) Next() {
	if it.n == nil {
		return
	}
	it.i++
	if it.i >= len(it.entries) {
		it.loadRow(it.n.next[0].Load(), 0)
	}
}

func (it *Iterator) Valid() bool   { return it.n != nil }
func (it *Iterator) Key() []byte   { return it.entries[it.i].key }
func (it *Iterator) Value() []byte { return it.entries[it.i].value }
func (it *Iterator) Err() error    { return nil }
