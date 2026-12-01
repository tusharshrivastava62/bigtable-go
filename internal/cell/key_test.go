package cell

import (
	"bytes"
	"math"
	"math/rand"
	"sort"
	"strings"
	"testing"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	keys := []Key{
		{Row: "com.cnn.www", Family: "contents", Qualifier: "", Timestamp: 6, Kind: KindPut},
		{Row: "com.cnn.www", Family: "anchor", Qualifier: "cnnsi.com", Timestamp: 9, Kind: KindPut},
		{Row: "a\x00b", Family: "f", Qualifier: "q\x00\x00", Timestamp: -5, Kind: KindDeleteColumn},
		{Row: "", Family: "f", Qualifier: "q", Timestamp: math.MaxInt64, Kind: KindPut},
		{Row: "r", Family: "", Qualifier: "", Timestamp: math.MinInt64, Kind: KindDeleteRow},
	}
	for _, k := range keys {
		got, err := DecodeKey(k.Encode())
		if err != nil {
			t.Fatalf("decode %+v: %v", k, err)
		}
		if got != k {
			t.Errorf("round trip: got %+v want %+v", got, k)
		}
	}
}

func TestVersionsSortNewestFirst(t *testing.T) {
	mk := func(ts int64) Key {
		return Key{Row: "r", Family: "f", Qualifier: "q", Timestamp: ts, Kind: KindPut}
	}
	if Compare(mk(9), mk(3)) >= 0 {
		t.Error("newer version must sort before older")
	}
	if Compare(mk(-1), mk(-7)) >= 0 {
		t.Error("ordering must hold for negative timestamps")
	}
	if Compare(mk(math.MaxInt64), mk(math.MinInt64)) >= 0 {
		t.Error("ordering must hold across the full int64 range")
	}
}

func TestRowAndFamilyDeletesSortFirst(t *testing.T) {
	delRow := Key{Row: "r", Timestamp: 5, Kind: KindDeleteRow}
	delFam := Key{Row: "r", Family: "f", Timestamp: 5, Kind: KindDeleteFamily}
	put := Key{Row: "r", Family: "f", Qualifier: "a", Timestamp: 100, Kind: KindPut}
	if !(Compare(delRow, delFam) < 0 && Compare(delFam, put) < 0) {
		t.Error("DeleteRow < DeleteFamily < any column in the family")
	}
}

func TestPrefixRowsDoNotInterleave(t *testing.T) {
	a := Key{Row: "ab", Family: "f", Qualifier: "q", Timestamp: 1, Kind: KindPut}
	b := Key{Row: "abc", Family: "a", Qualifier: "a", Timestamp: 1, Kind: KindPut}
	c := Key{Row: "ab\x00", Family: "a", Qualifier: "a", Timestamp: 1, Kind: KindPut}
	if !(Compare(a, c) < 0 && Compare(c, b) < 0) {
		t.Error("rows must sort lexicographically as strings")
	}
}

func randString(r *rand.Rand) string {
	n := r.Intn(4)
	var sb strings.Builder
	for i := 0; i < n; i++ {
		sb.WriteByte([]byte{0x00, 0x01, 'a', 'b', 0xFF}[r.Intn(5)])
	}
	return sb.String()
}

func structLess(a, b Key) int {
	switch {
	case a.Row != b.Row:
		return strings.Compare(a.Row, b.Row)
	case a.Family != b.Family:
		return strings.Compare(a.Family, b.Family)
	case a.Qualifier != b.Qualifier:
		return strings.Compare(a.Qualifier, b.Qualifier)
	case a.Timestamp != b.Timestamp:
		if a.Timestamp > b.Timestamp {
			return -1
		}
		return 1
	}
	return int(a.Kind) - int(b.Kind)
}

// The encoded order must match the field-by-field order from the paper for
// arbitrary byte strings, including ones containing the escape bytes.
func TestEncodingMatchesFieldOrder(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	keys := make([]Key, 2000)
	for i := range keys {
		keys[i] = Key{
			Row: randString(r), Family: randString(r), Qualifier: randString(r),
			Timestamp: int64(r.Intn(5)) - 2, Kind: Kind(1 + r.Intn(4)),
		}
	}
	sort.Slice(keys, func(i, j int) bool { return Compare(keys[i], keys[j]) < 0 })
	for i := 1; i < len(keys); i++ {
		if structLess(keys[i-1], keys[i]) > 0 {
			t.Fatalf("order mismatch at %d: %+v then %+v", i, keys[i-1], keys[i])
		}
	}
}

func TestValidate(t *testing.T) {
	bad := []Key{
		{Row: strings.Repeat("x", MaxRowKeySize+1), Family: "f", Kind: KindPut},
		{Row: "r", Family: "", Kind: KindPut},
		{Row: "r", Family: "f", Qualifier: "q", Kind: KindDeleteRow},
		{Row: "r", Family: "f", Qualifier: "q", Kind: KindDeleteFamily},
		{Row: "r", Family: "f", Kind: 0},
	}
	for _, k := range bad {
		if k.Validate() == nil {
			t.Errorf("expected %+v to be invalid", k)
		}
	}
	if err := (Key{Row: "r", Family: "f", Qualifier: "q", Kind: KindPut}).Validate(); err != nil {
		t.Errorf("valid key rejected: %v", err)
	}
}

func FuzzDecodeKey(f *testing.F) {
	f.Add(Key{Row: "r", Family: "f", Qualifier: "q", Timestamp: 3, Kind: KindPut}.Encode())
	f.Add([]byte{0x00})
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, b []byte) {
		k, err := DecodeKey(b)
		if err != nil {
			return
		}
		// Anything that decodes must re-encode to the same bytes.
		if string(k.Encode()) != string(b) {
			t.Fatalf("decode/encode mismatch for %x", b)
		}
	})
}

func TestRowPrefixAndEnd(t *testing.T) {
	k := Key{Row: "ab", Family: "f", Qualifier: "q", Timestamp: 1, Kind: KindPut}.Encode()
	if !bytes.HasPrefix(k, RowPrefix("ab")) {
		t.Error("key must start with its row prefix")
	}
	if bytes.Compare(k, RowEnd("ab")) >= 0 {
		t.Error("key must sort before RowEnd of its row")
	}
	// A longer row that extends "ab" must fall outside [prefix, end).
	other := Key{Row: "ab\x00", Family: "f", Qualifier: "q", Timestamp: 1, Kind: KindPut}.Encode()
	if bytes.Compare(other, RowEnd("ab")) < 0 {
		t.Error("row \"ab\\x00\" must sort after RowEnd(\"ab\")")
	}
}

func TestSplitRow(t *testing.T) {
	k := Key{Row: "a\x00b", Family: "f", Qualifier: "q", Timestamp: 1, Kind: KindPut}
	enc := k.Encode()
	rowEnc, rest, ok := SplitRow(enc)
	if !ok || !bytes.Equal(rowEnc, RowPrefix("a\x00b")) || len(rest) != len(enc)-len(rowEnc) {
		t.Errorf("SplitRow = %x, %x, %v", rowEnc, rest, ok)
	}
	for _, bad := range [][]byte{nil, {'a'}, {'a', 0x00}, {'a', 0x00, 0x07}} {
		if _, _, ok := SplitRow(bad); ok {
			t.Errorf("SplitRow(%x) should fail", bad)
		}
	}
}
