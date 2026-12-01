package sstable

import (
	"encoding/binary"
	"math"

	"github.com/cespare/xxhash/v2"
)

// Bloom filters (Section 6, "Bloom filters") let a read ask whether an SSTable
// might contain any data for a row/column pair, so most lookups for
// non-existent rows or columns never touch disk.
//
// One filter per SSTable holds four kinds of hash, each prefixed with a type
// byte:
//
//	row            any entry in the row
//	row-delete     a DeleteRow entry in the row
//	family-delete  a DeleteFamily entry for (row, family)
//	column         a Put or DeleteColumn entry for (row, family, qualifier)
//
// A column read must still see row and family deletions that cover the column,
// so MayContainColumn is true if any of those three could apply. The filter
// can therefore skip an SSTable only when it provably holds nothing relevant.
const (
	hashRow       byte = 'R'
	hashRowDelete byte = 'T'
	hashFamDelete byte = 'F'
	hashColumn    byte = 'C'
)

// hashFields hashes a type byte and length-prefixed fields with xxhash.
func hashFields(typ byte, fields ...string) uint64 {
	var stack [96]byte
	buf := append(stack[:0], typ)
	for _, f := range fields {
		buf = binary.AppendUvarint(buf, uint64(len(f)))
		buf = append(buf, f...)
	}
	return xxhash.Sum64(buf)
}

type bloomFilter struct {
	k     uint8
	nbits uint64
	bits  []byte
}

// newBloom sizes a filter for n keys at the given false-positive rate.
func newBloom(n int, fpr float64) *bloomFilter {
	if n < 1 {
		n = 1
	}
	m := math.Ceil(-float64(n) * math.Log(fpr) / (math.Ln2 * math.Ln2))
	if m < 64 {
		m = 64
	}
	k := int(math.Round(m / float64(n) * math.Ln2))
	if k < 1 {
		k = 1
	}
	if k > 30 {
		k = 30
	}
	nbits := uint64(m)
	return &bloomFilter{k: uint8(k), nbits: nbits, bits: make([]byte, (nbits+7)/8)}
}

// Probes use double hashing: the second hash is derived from the first by a
// rotation, and probe i is h1 + i*h2 (Kirsch and Mitzenmacher).
func (b *bloomFilter) add(h uint64) {
	delta := h>>17 | h<<47
	for i := uint8(0); i < b.k; i++ {
		bit := h % b.nbits
		b.bits[bit>>3] |= 1 << (bit & 7)
		h += delta
	}
}

func (b *bloomFilter) mayContain(h uint64) bool {
	delta := h>>17 | h<<47
	for i := uint8(0); i < b.k; i++ {
		bit := h % b.nbits
		if b.bits[bit>>3]&(1<<(bit&7)) == 0 {
			return false
		}
		h += delta
	}
	return true
}

// encode lays the filter out as k (1 byte), nbits (uvarint), bit array.
func (b *bloomFilter) encode() []byte {
	out := make([]byte, 0, len(b.bits)+12)
	out = append(out, b.k)
	out = binary.AppendUvarint(out, b.nbits)
	return append(out, b.bits...)
}

func decodeBloom(p []byte) (*bloomFilter, error) {
	if len(p) < 2 {
		return nil, ErrCorrupt
	}
	k := p[0]
	nbits, n := binary.Uvarint(p[1:])
	bits := p[1+n:]
	// Checking nbits against the byte count first keeps (nbits+7)/8 from
	// overflowing on a corrupt header.
	if n <= 0 || k == 0 || k > 30 || nbits == 0 || nbits > uint64(len(bits))*8 {
		return nil, ErrCorrupt
	}
	if uint64(len(bits)) != (nbits+7)/8 {
		return nil, ErrCorrupt
	}
	return &bloomFilter{k: k, nbits: nbits, bits: bits}, nil
}
