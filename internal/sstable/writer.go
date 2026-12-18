// Package sstable implements the SSTable file format (Section 4): a
// persistent, ordered, immutable map from keys to values. Each SSTable is a
// sequence of data blocks (64KB by default) followed by a block index; the
// index is loaded into memory when the file is opened, so a lookup needs one
// binary search in memory and one block read from disk.
//
// File layout:
//
//	[data block]...      entries, then a CRC-32C of the entries
//	[bloom block]        Bloom filter, then CRC-32C (Section 6)
//	[index block]        smallest key, then one entry per data block, then CRC-32C
//	[footer]             block locations, entry count, CRC-32C, magic
//
// Every block carries its own checksum and the reader verifies it on each
// read. Section 9 of the paper lists checksumming as one of the fixes for
// corruption seen in production.
package sstable

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
)

const (
	// DefaultBlockSize is the data block size from Section 4.
	DefaultBlockSize = 64 * 1024
	// DefaultBloomFalsePositiveRate is used when WriterOptions leaves it zero.
	DefaultBloomFalsePositiveRate = 0.01

	footerSize = 5*8 + 4 + 8
	magic      = uint64(0x62696774626c3031) // "bigtbl01"
	crcSize    = 4
)

var (
	// ErrCorrupt is returned when a checksum or structural check fails.
	ErrCorrupt = errors.New("sstable: corrupt file")
	// ErrKeyOrder is returned by Writer.Add for keys that are not strictly
	// increasing.
	ErrKeyOrder = errors.New("sstable: keys must be added in strictly increasing order")
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// WriterOptions tunes an SSTable writer.
type WriterOptions struct {
	// BlockSize is the target data block size in bytes. Zero means 64KB.
	BlockSize int
	// BloomFalsePositiveRate sizes the Bloom filter. Zero means 1%; a
	// negative value disables the filter.
	BloomFalsePositiveRate float64
}

type indexEntry struct {
	lastKey []byte
	offset  uint64
	length  uint64 // block length including its checksum
}

// Writer builds an SSTable. Keys must be added in increasing order.
type Writer struct {
	fs      gfs.FS
	name    string
	tmpName string
	file    gfs.WriteFile
	bw      *bufio.Writer
	opts    WriterOptions

	block    []byte
	offset   uint64
	index    []indexEntry
	smallest []byte
	lastKey  []byte
	entries  uint64
	hashes   []uint64
	lastRow  string
	haveRow  bool
	done     bool
}

// NewWriter starts a new SSTable. The data is written under a temporary name
// and renamed to name by Finish, so a crash never leaves a partial SSTable
// under the final name.
func NewWriter(fs gfs.FS, name string, opts WriterOptions) (*Writer, error) {
	if opts.BlockSize <= 0 {
		opts.BlockSize = DefaultBlockSize
	}
	if opts.BloomFalsePositiveRate == 0 {
		opts.BloomFalsePositiveRate = DefaultBloomFalsePositiveRate
	}
	tmp := name + ".tmp"
	f, err := fs.Create(tmp)
	if err != nil {
		return nil, err
	}
	return &Writer{
		fs: fs, name: name, tmpName: tmp, file: f,
		bw:   bufio.NewWriterSize(f, 256*1024),
		opts: opts,
	}, nil
}

// Add appends one entry. key is an encoded cell.Key.
func (w *Writer) Add(key, value []byte) error {
	if w.done {
		return errors.New("sstable: writer already finished")
	}
	if w.lastKey != nil && bytes.Compare(key, w.lastKey) <= 0 {
		return ErrKeyOrder
	}
	k, err := cell.DecodeKey(key)
	if err != nil {
		return fmt.Errorf("sstable: bad key: %w", err)
	}
	if w.opts.BloomFalsePositiveRate > 0 {
		w.addHashes(k)
	}
	if w.smallest == nil {
		w.smallest = append([]byte(nil), key...)
	}
	w.block = binary.AppendUvarint(w.block, uint64(len(key)))
	w.block = binary.AppendUvarint(w.block, uint64(len(value)))
	w.block = append(w.block, key...)
	w.block = append(w.block, value...)
	w.lastKey = append(w.lastKey[:0], key...)
	w.entries++
	if len(w.block) >= w.opts.BlockSize {
		return w.flushBlock()
	}
	return nil
}

func (w *Writer) addHashes(k cell.Key) {
	if !w.haveRow || k.Row != w.lastRow {
		w.hashes = append(w.hashes, hashFields(hashRow, k.Row))
		w.lastRow, w.haveRow = k.Row, true
	}
	switch k.Kind {
	case cell.KindDeleteRow:
		w.hashes = append(w.hashes, hashFields(hashRowDelete, k.Row))
	case cell.KindDeleteFamily:
		w.hashes = append(w.hashes, hashFields(hashFamDelete, k.Row, k.Family))
	default:
		w.hashes = append(w.hashes, hashFields(hashColumn, k.Row, k.Family, k.Qualifier))
	}
}

func (w *Writer) writeBlock(payload []byte) (offset, length uint64, err error) {
	offset = w.offset
	var sum [crcSize]byte
	binary.LittleEndian.PutUint32(sum[:], crc32.Checksum(payload, crcTable))
	if _, err = w.bw.Write(payload); err != nil {
		return
	}
	if _, err = w.bw.Write(sum[:]); err != nil {
		return
	}
	length = uint64(len(payload)) + crcSize
	w.offset += length
	return
}

func (w *Writer) flushBlock() error {
	if len(w.block) == 0 {
		return nil
	}
	// TODO(Section 6, Compression): compress each block on its own here, with a
	// per-locality-group choice of scheme, so a read decompresses only the block
	// it needs. The block's checksum would cover the compressed bytes, and the
	// index entry would record the scheme. Blocks are written uncompressed.
	off, n, err := w.writeBlock(w.block)
	if err != nil {
		return err
	}
	w.index = append(w.index, indexEntry{
		lastKey: append([]byte(nil), w.lastKey...), offset: off, length: n,
	})
	w.block = w.block[:0]
	return nil
}

// Finish writes the Bloom filter, index and footer, syncs the file and
// renames it into place.
func (w *Writer) Finish() error {
	if w.done {
		return errors.New("sstable: writer already finished")
	}
	w.done = true
	err := w.finish()
	if err != nil {
		w.file.Close()
		w.fs.Remove(w.tmpName)
	}
	return err
}

func (w *Writer) finish() error {
	if err := w.flushBlock(); err != nil {
		return err
	}
	var bloomOff, bloomLen uint64
	if w.opts.BloomFalsePositiveRate > 0 {
		bf := newBloom(len(w.hashes), w.opts.BloomFalsePositiveRate)
		for _, h := range w.hashes {
			bf.add(h)
		}
		var err error
		if bloomOff, bloomLen, err = w.writeBlock(bf.encode()); err != nil {
			return err
		}
	}

	var ib []byte
	ib = binary.AppendUvarint(ib, uint64(len(w.smallest)))
	ib = append(ib, w.smallest...)
	ib = binary.AppendUvarint(ib, uint64(len(w.index)))
	for _, e := range w.index {
		ib = binary.AppendUvarint(ib, uint64(len(e.lastKey)))
		ib = append(ib, e.lastKey...)
		ib = binary.AppendUvarint(ib, e.offset)
		ib = binary.AppendUvarint(ib, e.length)
	}
	indexOff, indexLen, err := w.writeBlock(ib)
	if err != nil {
		return err
	}

	var foot [footerSize]byte
	binary.LittleEndian.PutUint64(foot[0:], bloomOff)
	binary.LittleEndian.PutUint64(foot[8:], bloomLen)
	binary.LittleEndian.PutUint64(foot[16:], indexOff)
	binary.LittleEndian.PutUint64(foot[24:], indexLen)
	binary.LittleEndian.PutUint64(foot[32:], w.entries)
	binary.LittleEndian.PutUint32(foot[40:], crc32.Checksum(foot[:40], crcTable))
	binary.LittleEndian.PutUint64(foot[44:], magic)
	if _, err := w.bw.Write(foot[:]); err != nil {
		return err
	}
	if err := w.bw.Flush(); err != nil {
		return err
	}
	if err := w.file.Sync(); err != nil {
		return err
	}
	if err := w.file.Close(); err != nil {
		return err
	}
	return w.fs.Rename(w.tmpName, w.name)
}

// Abort discards a partially written SSTable.
func (w *Writer) Abort() {
	if w.done {
		return
	}
	w.done = true
	w.file.Close()
	w.fs.Remove(w.tmpName)
}

// EstimatedSize returns the bytes written or buffered so far.
func (w *Writer) EstimatedSize() uint64 { return w.offset + uint64(len(w.block)) }
