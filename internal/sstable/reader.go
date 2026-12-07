package sstable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"sort"
	"sync/atomic"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
)

// File is the part of a gfs.ReadFile the reader needs.
type File interface {
	io.ReaderAt
	Size() int64
	Close() error
}

// Stats counts reader activity. Benchmarks use it to measure how many disk
// reads the Bloom filter saves.
type Stats struct {
	BlockReads     atomic.Int64
	BloomChecks    atomic.Int64
	BloomNegatives atomic.Int64
}

// Reader serves lookups and scans from one SSTable. It is safe for concurrent
// use; each iterator is independent.
type Reader struct {
	f        File
	index    []indexEntry
	smallest []byte
	bloom    *bloomFilter
	entries  uint64
	cache    *BlockCache
	cacheID  uint64
	Stats    Stats
}

func corrupt(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrCorrupt, fmt.Sprintf(format, args...))
}

func (r *Reader) readChecked(off, length uint64) ([]byte, error) {
	size := uint64(r.f.Size())
	if length < crcSize || off > size || length > size-off {
		return nil, corrupt("block [%d,+%d) outside file of %d bytes", off, length, size)
	}
	buf := make([]byte, length)
	if _, err := r.f.ReadAt(buf, int64(off)); err != nil {
		return nil, err
	}
	payload, sum := buf[:length-crcSize], buf[length-crcSize:]
	if crc32.Checksum(payload, crcTable) != binary.LittleEndian.Uint32(sum) {
		return nil, corrupt("checksum mismatch in block at offset %d", off)
	}
	return payload, nil
}

// Open reads the footer, Bloom filter and block index of an SSTable.
func Open(f File) (*Reader, error) {
	size := f.Size()
	if size < footerSize {
		return nil, corrupt("file too small (%d bytes)", size)
	}
	var foot [footerSize]byte
	if _, err := f.ReadAt(foot[:], size-footerSize); err != nil {
		return nil, err
	}
	if binary.LittleEndian.Uint64(foot[44:]) != magic {
		return nil, corrupt("bad magic")
	}
	if crc32.Checksum(foot[:40], crcTable) != binary.LittleEndian.Uint32(foot[40:]) {
		return nil, corrupt("footer checksum mismatch")
	}
	bloomOff := binary.LittleEndian.Uint64(foot[0:])
	bloomLen := binary.LittleEndian.Uint64(foot[8:])
	indexOff := binary.LittleEndian.Uint64(foot[16:])
	indexLen := binary.LittleEndian.Uint64(foot[24:])

	r := &Reader{f: f, entries: binary.LittleEndian.Uint64(foot[32:])}
	if bloomLen > 0 {
		p, err := r.readChecked(bloomOff, bloomLen)
		if err != nil {
			return nil, err
		}
		if r.bloom, err = decodeBloom(p); err != nil {
			return nil, err
		}
	}
	ip, err := r.readChecked(indexOff, indexLen)
	if err != nil {
		return nil, err
	}
	if err := r.decodeIndex(ip, indexOff); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *Reader) decodeIndex(p []byte, dataEnd uint64) error {
	readBytes := func() ([]byte, bool) {
		n, w := binary.Uvarint(p)
		if w <= 0 || n > uint64(len(p)-w) {
			return nil, false
		}
		b := p[w : w+int(n)]
		p = p[w+int(n):]
		return b, true
	}
	readUint := func() (uint64, bool) {
		v, w := binary.Uvarint(p)
		if w <= 0 {
			return 0, false
		}
		p = p[w:]
		return v, true
	}
	var ok bool
	if r.smallest, ok = readBytes(); !ok {
		return corrupt("index: smallestt key")
	}
	n, ok := readUint()
	// Each entry takes at least 3 bytes, which bounds a corrupt count.
	if !ok || n > uint64(len(p))/3 {
		return corrupt("index: block count")
	}
	r.index = make([]indexEntry, 0, n)
	var prevEnd uint64
	for i := uint64(0); i < n; i++ {
		var e indexEntry
		if e.lastKey, ok = readBytes(); !ok {
			return corrupt("index: entry %d key", i)
		}
		if e.offset, ok = readUint(); !ok {
			return corrupt("index: entry %d offset", i)
		}
		if e.length, ok = readUint(); !ok {
			return corrupt("index: entry %d length", i)
		}
		if e.offset < prevEnd || e.length < crcSize || e.offset > dataEnd || e.length > dataEnd-e.offset {
			return corrupt("index: entry %d out of range", i)
		}
		if i > 0 && bytes.Compare(r.index[i-1].lastKey, e.lastKey) >= 0 {
			return corrupt("index: keys out of order at entry %d", i)
		}
		prevEnd = e.offset + e.length
		r.index = append(r.index, e)
	}
	if len(p) != 0 {
		return corrupt("index: trailing bytes")
	}
	return nil
}

// Close closes the underlying file.
func (r *Reader) Close() error { return r.f.Close() }

// NumEntries returns the number of entries in the SSTable.
func (r *Reader) NumEntries() uint64 { return r.entries }

// NumBlocks returns the number of data blocks.
func (r *Reader) NumBlocks() int { return len(r.index) }

// Smallest returns the smallestt encoded key, or nil for an empty SSTable.
func (r *Reader) Smallest() []byte {
	if len(r.index) == 0 {
		return nil
	}
	return r.smallest
}

// Largest returns the largest encoded key, or nil for an empty SSTable.
func (r *Reader) Largest() []byte {
	if len(r.index) == 0 {
		return nil
	}
	return r.index[len(r.index)-1].lastKey
}

// Size returns the size of the SSTable file in bytes.
func (r *Reader) Size() int64 { return r.f.Size() }

// BlockLastKeys returns the last key of each data block, in order. They are a
// cheap sample of the SSTable's key distribution, used to pick a split point.
func (r *Reader) BlockLastKeys() [][]byte {
	out := make([][]byte, len(r.index))
	for i, e := range r.index {
		out[i] = e.lastKey
	}
	return out
}

// HasBloomFilter reports whether the SSTable was written with a Bloom filter.
func (r *Reader) HasBloomFilter() bool { return r.bloom != nil }

func (r *Reader) check(hashes ...uint64) bool {
	if r.bloom == nil {
		return true
	}
	r.Stats.BloomChecks.Add(1)
	for _, h := range hashes {
		if r.bloom.mayContain(h) {
			return true
		}
	}
	r.Stats.BloomNegatives.Add(1)
	return false
}

// MayContainRow reports whether the SSTable might hold any entry for row. A
// false result is definite; true may be a false positive.
func (r *Reader) MayContainRow(row string) bool {
	return r.check(hashFields(hashRow, row))
}

// MayContainColumn reports whether the SSTable might hold an entry that
// affects the column: a value or column deletion, or a row or family deletion
// that covers it.
func (r *Reader) MayContainColumn(row, family, qualifier string) bool {
	return r.check(
		hashFields(hashColumn, row, family, qualifier),
		hashFields(hashFamDelete, row, family),
		hashFields(hashRowDelete, row),
	)
}

// UseCache makes the reader keep its data blocks in c. Call it before the
// reader is shared.
func (r *Reader) UseCache(c *BlockCache) {
	r.cache = c
	if c != nil {
		r.cacheID = c.nextID.Add(1)
	}
}

// readBlock returns data block i. BlockReads counts reads from the file, so a
// cache hit does not count.
func (r *Reader) readBlock(i int) ([]byte, error) {
	if r.cache != nil {
		if b, ok := r.cache.get(blockKey{r.cacheID, i}); ok {
			return b, nil
		}
	}
	r.Stats.BlockReads.Add(1)
	b, err := r.readChecked(r.index[i].offset, r.index[i].length)
	if err == nil && r.cache != nil {
		r.cache.put(blockKey{r.cacheID, i}, b)
	}
	return b, err
}

// Iterator implements cell.Iterator over an SSTable.
type Iterator struct {
	r     *Reader
	blk   int
	data  []byte
	pos   int
	key   []byte
	val   []byte
	valid bool
	err   error
}

var _ cell.Iterator = (*Iterator)(nil)

// NewIterator returns an iterator positioned before the first entry; call
// Seek before use.
func (r *Reader) NewIterator() *Iterator { return &Iterator{r: r} }

func (it *Iterator) fail(err error) {
	it.err, it.valid = err, false
}

func (it *Iterator) loadBlock(i int) bool {
	if i >= len(it.r.index) {
		it.valid = false
		return false
	}
	data, err := it.r.readBlock(i)
	if err != nil {
		it.fail(err)
		return false
	}
	it.blk, it.data, it.pos = i, data, 0
	return true
}

// advance decodes the entry at pos, moving to the next block when the current
// one is exhausted.
func (it *Iterator) advance() {
	for it.pos >= len(it.data) {
		if !it.loadBlock(it.blk + 1) {
			return
		}
	}
	p := it.data[it.pos:]
	kl, n1 := binary.Uvarint(p)
	if n1 <= 0 {
		it.fail(corrupt("entry key length"))
		return
	}
	vl, n2 := binary.Uvarint(p[n1:])
	if n2 <= 0 {
		it.fail(corrupt("entry value length"))
		return
	}
	rest := p[n1+n2:]
	if kl > uint64(len(rest)) || vl > uint64(len(rest))-kl {
		it.fail(corrupt("entry overruns block"))
		return
	}
	it.key = rest[:kl]
	it.val = rest[kl : kl+vl]
	it.pos += n1 + n2 + int(kl+vl)
	it.valid = true
}

func (it *Iterator) Seek(target []byte) {
	it.err, it.valid = nil, false
	idx := it.r.index
	i := sort.Search(len(idx), func(i int) bool {
		return bytes.Compare(idx[i].lastKey, target) >= 0
	})
	if i == len(idx) || !it.loadBlock(i) {
		return
	}
	// The block's last key is >= target, so the scan below terminates inside it.
	for {
		it.advance()
		if !it.valid || bytes.Compare(it.key, target) >= 0 {
			return
		}
	}
}

func (it *Iterator) Next() {
	if !it.valid {
		return
	}
	it.advance()
}

func (it *Iterator) Valid() bool   { return it.valid }
func (it *Iterator) Key() []byte   { return it.key }
func (it *Iterator) Value() []byte { return it.val }
func (it *Iterator) Err() error    { return it.err }
