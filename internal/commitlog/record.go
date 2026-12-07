// Package commitlog implements the commit log of a tablet server
// (Section 5.3). Valid mutations are written to the log before they are
// applied to the memtable, so a tablet can be rebuilt after a crash by
// replaying the log from its redo point.
//
// Following Section 6, "Commit-log implementation", a tablet server keeps one
// log for all of its tablets rather than one per tablet. Mutations for
// different tablets are co-mingled in the same file, which keeps the number of
// concurrently written files small and lets group commit batch more writes. The
// cost is paid at recovery time, when the log is sorted by (table, row,
// sequence number) so each tablet's mutations are contiguous (see SortSegment).
//
// On disk the log is a series of segment files. A segment is a series of
// frames, and a frame holds one group-commit batch:
//
//	[crc32c of the rest, 4 bytes][length, 4 bytes][payload]
//	payload = uvarint count, then count records each prefixed by a uvarint length
//
// A batch is acknowledged only after the whole frame has been synced, so a
// crash can tear at most the final frame of a segment. The reader tolerates
// that and treats a bad frame anywhere else as corruption.
package commitlog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
)

const (
	// A frame starts with a header: a checksum of everything after it, the
	// payload length, and a checksum of the length alone. The length checksum is
	// what lets a reader tell a frame that was cut short by a crash (its header is
	// intact and says more bytes were coming) from one whose length was damaged.
	frameHeaderSize = 12
	// maxRecordSize bounds one mutation record.
	maxRecordSize = 4 << 20
	// maxBatchBytes bounds one group-commit frame. It also bounds how much
	// of a segment tail can be a torn write.
	maxBatchBytes = 8 << 20
	// softBatchBytes is where the dispatcher stops adding records to a batch.
	softBatchBytes = 1 << 20
)

var (
	// ErrCorrupt is returned when a segment fails a checksum or structural
	// check somewhere other than its final frame.
	ErrCorrupt = errors.New("commitlog: corrupt segment")
	// ErrRecordTooLarge is returned by Append for oversized mutations.
	ErrRecordTooLarge = errors.New("commitlog: record too large")
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Record is one committed row mutation: the cells written to a single row of a
// table, applied atomically (Section 2).
type Record struct {
	// Seq is assigned by the log. Sequence numbers increase in append order
	// and let replay discard duplicates (Section 6).
	Seq   uint64
	Table string
	Row   string
	Cells []cell.Cell
}

// seqOffset is where the fixed-width sequence number sits in an encoded
// record, so the log can fill it in after encoding.
const seqOffset = 0

func appendString(dst []byte, s string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}

func encodeRecord(r Record) ([]byte, error) {
	if err := validate(r); err != nil {
		return nil, err
	}
	b := make([]byte, 8, 64)
	binary.LittleEndian.PutUint64(b[seqOffset:], r.Seq)
	b = appendString(b, r.Table)
	b = appendString(b, r.Row)
	b = binary.AppendUvarint(b, uint64(len(r.Cells)))
	for _, c := range r.Cells {
		key := c.Key.Encode()
		b = binary.AppendUvarint(b, uint64(len(key)))
		b = append(b, key...)
		b = binary.AppendUvarint(b, uint64(len(c.Value)))
		b = append(b, c.Value...)
	}
	if len(b) > maxRecordSize {
		return nil, ErrRecordTooLarge
	}
	return b, nil
}

func validate(r Record) error {
	if r.Table == "" {
		return errors.New("commitlog: record needs a table")
	}
	if len(r.Cells) == 0 {
		return errors.New("commitlog: record has no cells")
	}
	for _, c := range r.Cells {
		if c.Key.Row != r.Row {
			return errors.New("commitlog: cell does not belong to the record's row")
		}
		if err := c.Key.Validate(); err != nil {
			return err
		}
	}
	return nil
}

type decoder struct {
	b   []byte
	err error
}

func (d *decoder) uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.err = ErrCorrupt
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) bytes() []byte {
	n := d.uvarint()
	if d.err != nil {
		return nil
	}
	if n > uint64(len(d.b)) {
		d.err = ErrCorrupt
		return nil
	}
	out := d.b[:n]
	d.b = d.b[n:]
	return out
}

func decodeRecord(b []byte) (Record, error) {
	if len(b) < 8 {
		return Record{}, ErrCorrupt
	}
	r := Record{Seq: binary.LittleEndian.Uint64(b[seqOffset:])}
	d := &decoder{b: b[8:]}
	r.Table = string(d.bytes())
	r.Row = string(d.bytes())
	n := d.uvarint()
	// Every cell takes at least two bytes, which bounds a corrupt count.
	if d.err == nil && n > uint64(len(d.b))/2 {
		d.err = ErrCorrupt
	}
	for i := uint64(0); d.err == nil && i < n; i++ {
		kb := d.bytes()
		vb := d.bytes()
		if d.err != nil {
			break
		}
		k, err := cell.DecodeKey(kb)
		if err != nil || k.Row != r.Row {
			d.err = ErrCorrupt
			break
		}
		r.Cells = append(r.Cells, cell.Cell{Key: k, Value: append([]byte(nil), vb...)})
	}
	if d.err != nil {
		return Record{}, d.err
	}
	if len(d.b) != 0 {
		return Record{}, ErrCorrupt
	}
	return r, nil
}

// buildFrame wraps encoded records in a checksummed frame.
func buildFrame(recs [][]byte) []byte {
	size := binary.MaxVarintLen64
	for _, r := range recs {
		size += binary.MaxVarintLen64 + len(r)
	}
	buf := make([]byte, frameHeaderSize, frameHeaderSize+size)
	buf = binary.AppendUvarint(buf, uint64(len(recs)))
	for _, r := range recs {
		buf = binary.AppendUvarint(buf, uint64(len(r)))
		buf = append(buf, r...)
	}
	binary.LittleEndian.PutUint32(buf[4:], uint32(len(buf)-frameHeaderSize))
	binary.LittleEndian.PutUint32(buf[8:], crc32.Checksum(buf[4:8], crcTable))
	binary.LittleEndian.PutUint32(buf[0:], crc32.Checksum(buf[4:], crcTable))
	return buf
}

// decodeFramePayload parses the records of one frame.
func decodeFramePayload(p []byte) ([]Record, error) {
	d := &decoder{b: p}
	n := d.uvarint()
	if d.err == nil && n > uint64(len(p)) {
		return nil, ErrCorrupt
	}
	recs := make([]Record, 0, n)
	for i := uint64(0); d.err == nil && i < n; i++ {
		rb := d.bytes()
		if d.err != nil {
			break
		}
		r, err := decodeRecord(rb)
		if err != nil {
			return nil, fmt.Errorf("%w: record %d: %v", ErrCorrupt, i, err)
		}
		recs = append(recs, r)
	}
	if d.err != nil {
		return nil, d.err
	}
	if len(d.b) != 0 {
		return nil, ErrCorrupt
	}
	return recs, nil
}
