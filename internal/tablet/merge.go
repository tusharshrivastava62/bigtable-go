package tablet

import (
	"bytes"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
)

// mergeIter presents several key-ordered iterators as one (Section 5.3: a read
// is executed on a merged view of the sequence of SSTables and the memtable).
// Sources are ordered newest first; when two hold the same key, the newest
// wins and the others are skipped.
type mergeIter struct {
	children []cell.Iterator
	cur      int
	buf      []byte
	err      error
}

var _ cell.Iterator = (*mergeIter)(nil)

func newMergeIter(children []cell.Iterator) *mergeIter {
	return &mergeIter{children: children, cur: -1}
}

func (m *mergeIter) pick() {
	m.cur = -1
	for i, c := range m.children {
		if !c.Valid() {
			if err := c.Err(); err != nil && m.err == nil {
				m.err = err
			}
			continue
		}
		if m.cur < 0 || bytes.Compare(c.Key(), m.children[m.cur].Key()) < 0 {
			m.cur = i
		}
	}
	if m.err != nil {
		m.cur = -1
	}
}

func (m *mergeIter) Seek(key []byte) {
	m.err = nil
	for _, c := range m.children {
		c.Seek(key)
	}
	m.pick()
}

func (m *mergeIter) Next() {
	if m.cur < 0 {
		return
	}
	m.buf = append(m.buf[:0], m.children[m.cur].Key()...)
	for _, c := range m.children {
		if c.Valid() && bytes.Equal(c.Key(), m.buf) {
			c.Next()
		}
	}
	m.pick()
}

// source returns the index of the child the current key came from.
func (m *mergeIter) source() int { return m.cur }

func (m *mergeIter) Valid() bool   { return m.cur >= 0 }
func (m *mergeIter) Key() []byte   { return m.children[m.cur].Key() }
func (m *mergeIter) Value() []byte { return m.children[m.cur].Value() }
func (m *mergeIter) Err() error    { return m.err }
