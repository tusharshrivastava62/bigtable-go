package client

import (
	"sync"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
)

// History records the operations a client performs, with when each began and
// ended, so that a checker can ask whether they could have happened one at a time
// in some order consistent with real time (linearizability). It is safe for
// concurrent use and can be shared by several clients.
type History struct {
	mu    sync.Mutex
	start time.Time
	ops   []Op
}

// NewHistory returns an empty history. Times are nanoseconds on one monotonic
// clock, so operations from different clients in the same process are ordered.
func NewHistory() *History { return &History{start: time.Now()} }

// Kind says what an operation was.
type Kind int

const (
	KindMutate Kind = iota + 1
	KindRead
)

// Op is one recorded operation.
type Op struct {
	Client int
	Kind   Kind
	Table  string
	Row    string
	// For a mutation: what was asked.
	Mutations []tablet.Mutation
	// For a read: the cells returned (latest version of each column).
	Cells []cell.Cell
	// Call and Return are when the operation began and finished, in nanoseconds.
	Call, Return int64
	// Err is how it failed, if it did. A failed mutation may or may not have taken
	// effect; see Definite.
	Err error
	// Definite is true if a failed mutation certainly did not take effect: it was
	// refused before anything was written. Reads have no effect either way.
	Definite bool
}

func (h *History) now() int64 { return int64(time.Since(h.start)) }

func (h *History) add(op Op) {
	h.mu.Lock()
	h.ops = append(h.ops, op)
	h.mu.Unlock()
}

// Operations returns a copy of what has been recorded.
func (h *History) Operations() []Op {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]Op(nil), h.ops...)
}
