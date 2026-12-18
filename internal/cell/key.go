// Package cell defines the Bigtable data model (Section 2): a cell is addressed
// by (row, column, timestamp) and holds an uninterpreted byte string. A column
// is family:qualifier.
//
// Keys are stored in SSTables and the memtable in a single byte-comparable
// encoding, so a plain bytes.Compare gives the order the paper requires: rows
// ascending, columns ascending within a row, and versions newest first within
// a column.
package cell

import (
	"bytes"
	"errors"
	"fmt"
)

// Kind distinguishes a value from the deletion entries that suppress older
// data (Section 5.4: SSTables produced by non-major compactions can contain
// special deletion entries).
type Kind uint8

const (
	// KindDeleteRow suppresses every cell in the row with timestamp <= Timestamp.
	// Its family and qualifier are empty, so it sorts before all cells in the row.
	KindDeleteRow Kind = 1
	// KindDeleteFamily suppresses every cell in the family with timestamp <=
	// Timestamp. Its qualifier is empty.
	KindDeleteFamily Kind = 2
	// KindDeleteColumn suppresses every version of one column with timestamp <=
	// Timestamp.
	KindDeleteColumn Kind = 3
	// KindPut is an ordinary value.
	KindPut Kind = 4
)

func (k Kind) valid() bool { return k >= KindDeleteRow && k <= KindPut }

func (k Kind) String() string {
	switch k {
	case KindDeleteRow:
		return "DeleteRow"
	case KindDeleteFamily:
		return "DeleteFamily"
	case KindDeleteColumn:
		return "DeleteColumn"
	case KindPut:
		return "Put"
	}
	return fmt.Sprintf("Kind(%d)", uint8(k))
}

// Key identifies one version of one cell, or one deletion entry.
type Key struct {
	Row       string
	Family    string
	Qualifier string
	// Timestamp is in microseconds, either assigned by the tablet server or
	// by the client (Section 2).
	Timestamp int64
	Kind      Kind
}

// Cell is a key with its value. Deletion entries carry no value.
type Cell struct {
	Key   Key
	Value []byte
}

// Strings are escaped so that the encoding of a prefix sorts before the
// encoding of any longer string: 0x00 becomes 0x00 0xFF, and a field ends with
// 0x00 0x01. Row keys may be arbitrary strings up to 64KB (Section 2).
const (
	escByte  = 0x00
	escZero  = 0xFF
	termByte = 0x01
)

// MaxRowKeySize is the largest row key the paper allows (Section 2).
const MaxRowKeySize = 64 * 1024

var (
	// ErrBadKey is returned when an encoded key cannot be decoded.
	ErrBadKey = errors.New("cell: malformed key")
	// ErrRowTooLarge is returned for row keys over MaxRowKeySize.
	ErrRowTooLarge = errors.New("cell: row key exceeds 64KB")
)

func appendField(dst []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		c := s[i]
		dst = append(dst, c)
		if c == escByte {
			dst = append(dst, escZero)
		}
	}
	return append(dst, escByte, termByte)
}

// readField consumes one escaped field from b and returns it with the rest.
func readField(b []byte) (string, []byte, error) {
	var out []byte
	for i := 0; i < len(b); i++ {
		if b[i] != escByte {
			out = append(out, b[i])
			continue
		}
		if i+1 >= len(b) {
			return "", nil, ErrBadKey
		}
		switch b[i+1] {
		case termByte:
			return string(out), b[i+2:], nil
		case escZero:
			out = append(out, escByte)
			i++
		default:
			return "", nil, ErrBadKey
		}
	}
	return "", nil, ErrBadKey
}

// Timestamps are stored so that a larger timestamp sorts first: flip the sign
// bit so signed order matches unsigned order, then invert.
func encodeTimestamp(dst []byte, ts int64) []byte {
	v := ^(uint64(ts) ^ (1 << 63))
	return append(dst,
		byte(v>>56), byte(v>>48), byte(v>>40), byte(v>>32),
		byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
}

func decodeTimestamp(b []byte) int64 {
	v := uint64(b[0])<<56 | uint64(b[1])<<48 | uint64(b[2])<<40 | uint64(b[3])<<32 |
		uint64(b[4])<<24 | uint64(b[5])<<16 | uint64(b[6])<<8 | uint64(b[7])
	return int64(^v ^ (1 << 63))
}

// AppendEncoded appends the byte-comparable encoding of k to dst.
func (k Key) AppendEncoded(dst []byte) []byte {
	dst = appendField(dst, k.Row)
	dst = appendField(dst, k.Family)
	dst = appendField(dst, k.Qualifier)
	dst = encodeTimestamp(dst, k.Timestamp)
	return append(dst, byte(k.Kind))
}

// Encode returns the byte-comparable encoding of k.
func (k Key) Encode() []byte {
	return k.AppendEncoded(make([]byte, 0, len(k.Row)+len(k.Family)+len(k.Qualifier)+15))
}

// Validate reports whether k can be stored.
func (k Key) Validate() error {
	if len(k.Row) > MaxRowKeySize {
		return ErrRowTooLarge
	}
	if !k.Kind.valid() {
		return fmt.Errorf("cell: invalid kind %d", uint8(k.Kind))
	}
	switch k.Kind {
	case KindDeleteRow:
		if k.Family != "" || k.Qualifier != "" {
			return errors.New("cell: DeleteRow must have empty family and qualifier")
		}
	case KindDeleteFamily:
		if k.Family == "" || k.Qualifier != "" {
			return errors.New("cell: DeleteFamily needs a family and no qualifier")
		}
	default:
		if k.Family == "" {
			return errors.New("cell: column key needs a family")
		}
	}
	return nil
}

// DecodeKey parses an encoded key.
func DecodeKey(b []byte) (Key, error) {
	var k Key
	var err error
	if k.Row, b, err = readField(b); err != nil {
		return Key{}, err
	}
	if k.Family, b, err = readField(b); err != nil {
		return Key{}, err
	}
	if k.Qualifier, b, err = readField(b); err != nil {
		return Key{}, err
	}
	if len(b) != 9 {
		return Key{}, ErrBadKey
	}
	k.Timestamp = decodeTimestamp(b[:8])
	k.Kind = Kind(b[8])
	if !k.Kind.valid() {
		return Key{}, ErrBadKey
	}
	return k, nil
}

// Compare orders keys the same way their encodings compare as bytes.
func Compare(a, b Key) int {
	return bytes.Compare(a.Encode(), b.Encode())
}

// SameColumn reports whether a and b address the same row and column.
func SameColumn(a, b Key) bool {
	return a.Row == b.Row && a.Family == b.Family && a.Qualifier == b.Qualifier
}

// RowPrefix returns the encoded prefix shared by every key in row.
func RowPrefix(row string) []byte {
	return appendField(nil, row)
}

// RowEnd returns the smallest encoded key greater than every key in row, so
// [RowPrefix(row), RowEnd(row)) spans exactly that row.
func RowEnd(row string) []byte {
	p := RowPrefix(row)
	p[len(p)-1] = termByte + 1
	return p
}

// FamilyPrefix returns the encoded prefix shared by every key of a family in a
// row, including its family deletion entries.
func FamilyPrefix(row, family string) []byte {
	return appendField(appendField(nil, row), family)
}

// FamilyEnd returns the smallest encoded key greater than every key of the
// family in the row.
func FamilyEnd(row, family string) []byte {
	p := FamilyPrefix(row, family)
	p[len(p)-1] = termByte + 1
	return p
}

// ColumnPrefix returns the encoded prefix shared by every version of a column.
func ColumnPrefix(row, family, qualifier string) []byte {
	return appendField(FamilyPrefix(row, family), qualifier)
}

// ColumnEnd returns the smallest encoded key greater than every key of the
// column.
func ColumnEnd(row, family, qualifier string) []byte {
	p := ColumnPrefix(row, family, qualifier)
	p[len(p)-1] = termByte + 1
	return p
}

// SplitRow splits an encoded key into its encoded row prefix and the rest.
// It reports false if b does not begin with a complete encoded row.
func SplitRow(b []byte) (rowEnc, rest []byte, ok bool) {
	for i := 0; i < len(b); i++ {
		if b[i] != escByte {
			continue
		}
		if i+1 >= len(b) {
			return nil, nil, false
		}
		switch b[i+1] {
		case termByte:
			return b[:i+2], b[i+2:], true
		case escZero:
			i++
		default:
			return nil, nil, false
		}
	}
	return nil, nil, false
}
