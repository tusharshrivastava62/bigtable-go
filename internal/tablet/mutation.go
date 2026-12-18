package tablet

import (
	"encoding/binary"
	"errors"
)

// Op is the kind of a single-row mutation (Section 3).
type Op uint8

const (
	OpSet Op = iota + 1
	OpDeleteColumn
	OpDeleteFamily
	OpDeleteRow
	OpIncrement
)

// Mutation is one operation within an atomic single-row update. A Timestamp of
// zero means the tablet assigns one (microseconds, increasing).
//
// A delete with timestamp T hides every version at or below T. Within one
// Mutate call, tablet-assigned timestamps increase in operation order, so
// "delete the column, then set it" leaves the new value visible and "set it,
// then delete it" does not.
type Mutation struct {
	Op        Op
	Family    string
	Qualifier string
	Timestamp int64
	Value     []byte
	Delta     int64
}

// Set writes a value with a tablet-assigned timestamp.
func Set(family, qualifier string, value []byte) Mutation {
	return Mutation{Op: OpSet, Family: family, Qualifier: qualifier, Value: value}
}

// SetAt writes a value with a client-chosen timestamp (Section 2).
func SetAt(family, qualifier string, ts int64, value []byte) Mutation {
	return Mutation{Op: OpSet, Family: family, Qualifier: qualifier, Timestamp: ts, Value: value}
}

// DeleteColumn hides every version of one column up to now.
func DeleteColumn(family, qualifier string) Mutation {
	return Mutation{Op: OpDeleteColumn, Family: family, Qualifier: qualifier}
}

// DeleteColumnAt hides every version of one column up to and including ts.
func DeleteColumnAt(family, qualifier string, ts int64) Mutation {
	return Mutation{Op: OpDeleteColumn, Family: family, Qualifier: qualifier, Timestamp: ts}
}

// DeleteFamily hides every column of a family up to now.
func DeleteFamily(family string) Mutation {
	return Mutation{Op: OpDeleteFamily, Family: family}
}

// DeleteFamilyAt hides every column of a family up to and including ts.
func DeleteFamilyAt(family string, ts int64) Mutation {
	return Mutation{Op: OpDeleteFamily, Family: family, Timestamp: ts}
}

// DeleteRow hides every cell of the row up to now.
func DeleteRow() Mutation { return Mutation{Op: OpDeleteRow} }

// DeleteRowAt hides every cell of the row up to and including ts.
func DeleteRowAt(ts int64) Mutation { return Mutation{Op: OpDeleteRow, Timestamp: ts} }

// Increment adds delta to an integer counter cell (Section 3: cells can be used
// as integer counters). A missing cell counts as zero. Increments see the
// committed value of the cell plus earlier increments in the same mutation.
func Increment(family, qualifier string, delta int64) Mutation {
	return Mutation{Op: OpIncrement, Family: family, Qualifier: qualifier, Delta: delta}
}

// ErrNotCounter is returned when an increment targets a cell whose value is not
// an 8-byte integer.
var ErrNotCounter = errors.New("tablet: cell is not an 8-byte counter")

// EncodeCounter encodes a counter value as stored in a cell.
func EncodeCounter(v int64) []byte {
	return binary.BigEndian.AppendUint64(nil, uint64(v))
}

// DecodeCounter decodes a counter cell's value.
func DecodeCounter(b []byte) (int64, error) {
	if len(b) != 8 {
		return 0, ErrNotCounter
	}
	return int64(binary.BigEndian.Uint64(b)), nil
}

// Check is a precondition on one column: it holds when the newest live cell of
// the column has exactly Timestamp, or, with a zero Timestamp, when the column
// has no live cell.
type Check struct {
	Family, Qualifier string
	Timestamp         int64
}
