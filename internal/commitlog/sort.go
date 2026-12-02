package commitlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sort"
	"strings"

	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
)

// Recovering from a dead server's commit log (Section 6, commit-log
// implementation).
//
// A server keeps one log for all its tablets, so a tablet's mutations are mixed
// with every other tablet's. When the server dies, its tablets go to many other
// servers, and if each of them read the whole log to pick out its own mutations
// the log would be read once per server. Instead the log is divided into segments
// (64MB in the paper), each segment is sorted by (table, row, sequence number),
// and a recovering tablet finds its mutations contiguous: it reads them with one
// seek and a sequential scan. The sorting is done in parallel by different tablet
// servers, coordinated by the master.
//
// A sorted segment is a file of frames in the same format as the log, plus an
// index file with one entry per frame, holding the frame's position and the first
// and last (table, row) in it.

const (
	sortedFrameRecords = 256
	indexMagic         = "BTIX0001"
	// SortedDir is where a log's sorted segments live, inside the log's directory.
	SortedDir = "sorted"
	doneFile  = "DONE"
)

func recordLess(a, b Record) bool {
	if a.Table != b.Table {
		return a.Table < b.Table
	}
	if a.Row != b.Row {
		return a.Row < b.Row
	}
	return a.Seq < b.Seq
}

type frameRef struct {
	offset, length       uint64
	count                uint64
	firstTable, firstRow string
	lastTable, lastRow   string
}

func appendStr(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func encodeIndex(frames []frameRef) []byte {
	b := append([]byte(nil), indexMagic...)
	b = binary.AppendUvarint(b, uint64(len(frames)))
	for _, f := range frames {
		b = binary.AppendUvarint(b, f.offset)
		b = binary.AppendUvarint(b, f.length)
		b = binary.AppendUvarint(b, f.count)
		b = appendStr(b, f.firstTable)
		b = appendStr(b, f.firstRow)
		b = appendStr(b, f.lastTable)
		b = appendStr(b, f.lastRow)
	}
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, crcTable))
}

func decodeIndex(b []byte) ([]frameRef, error) {
	if len(b) < len(indexMagic)+4 || string(b[:len(indexMagic)]) != indexMagic {
		return nil, ErrCorrupt
	}
	body, sum := b[:len(b)-4], binary.LittleEndian.Uint32(b[len(b)-4:])
	if crc32.Checksum(body, crcTable) != sum {
		return nil, ErrCorrupt
	}
	d := &decoder{b: body[len(indexMagic):]}
	n := d.uvarint()
	if d.err == nil && n > uint64(len(d.b)) {
		return nil, ErrCorrupt
	}
	frames := make([]frameRef, 0, n)
	for i := uint64(0); d.err == nil && i < n; i++ {
		var f frameRef
		f.offset, f.length, f.count = d.uvarint(), d.uvarint(), d.uvarint()
		f.firstTable, f.firstRow = string(d.bytes()), string(d.bytes())
		f.lastTable, f.lastRow = string(d.bytes()), string(d.bytes())
		frames = append(frames, f)
	}
	if d.err != nil || len(d.b) != 0 {
		return nil, ErrCorrupt
	}
	return frames, nil
}

// SortSegment rewrites a segment with its records ordered by (table, row,
// sequence number) and writes an index beside it, returning how many records it
// wrote. Records that appear twice because of a writer switch share a sequence
// number and are written once. The files are built under temporary names and
// renamed into place, the index last, so a sorted segment with an index is
// always complete.
func SortSegment(fs gfs.FS, src, dst string) (int, error) {
	res, err := ReadSegment(fs, src)
	if err != nil {
		return 0, err
	}
	recs := res.Records
	sort.SliceStable(recs, func(i, j int) bool { return recordLess(recs[i], recs[j]) })

	tmp := dst + ".tmp"
	w, err := fs.Create(tmp)
	if err != nil {
		return 0, err
	}
	fail := func(err error) (int, error) {
		w.Close()
		fs.Remove(tmp)
		return 0, err
	}
	var (
		written int
		offset  uint64
		frames  []frameRef
		batch   [][]byte
		batchR  []Record
	)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		frame := buildFrame(batch)
		if _, err := w.Write(frame); err != nil {
			return err
		}
		first, last := batchR[0], batchR[len(batchR)-1]
		frames = append(frames, frameRef{
			offset: offset, length: uint64(len(frame)), count: uint64(len(batch)),
			firstTable: first.Table, firstRow: first.Row, lastTable: last.Table, lastRow: last.Row,
		})
		offset += uint64(len(frame))
		batch, batchR = batch[:0], batchR[:0]
		return nil
	}
	for i, r := range recs {
		if i > 0 && recs[i-1].Table == r.Table && recs[i-1].Row == r.Row && recs[i-1].Seq == r.Seq {
			continue
		}
		enc, err := encodeRecord(r)
		if err != nil {
			return fail(err)
		}
		batch, batchR = append(batch, enc), append(batchR, r)
		written++
		if len(batch) == sortedFrameRecords {
			if err := flush(); err != nil {
				return fail(err)
			}
		}
	}
	if err := flush(); err != nil {
		return fail(err)
	}
	if err := w.Sync(); err != nil {
		return fail(err)
	}
	if err := w.Close(); err != nil {
		fs.Remove(tmp)
		return 0, err
	}
	if err := fs.Rename(tmp, dst); err != nil {
		fs.Remove(tmp)
		return 0, err
	}
	idx, err := fs.Create(dst + ".idx.tmp")
	if err != nil {
		return 0, err
	}
	if _, err := idx.Write(encodeIndex(frames)); err != nil {
		idx.Close()
		return 0, err
	}
	if err := idx.Sync(); err != nil {
		idx.Close()
		return 0, err
	}
	if err := idx.Close(); err != nil {
		return 0, err
	}
	if err := fs.Rename(dst+".idx.tmp", dst+".idx"); err != nil {
		return 0, err
	}
	return written, nil
}

// SortedSegment is a sorted segment opened for range reads.
type SortedSegment struct {
	fs     gfs.FS
	path   string
	frames []frameRef
}

// OpenSorted opens a sorted segment and loads its index.
func OpenSorted(fs gfs.FS, path string) (*SortedSegment, error) {
	f, err := fs.Open(path + ".idx")
	if err != nil {
		return nil, err
	}
	defer f.Close()
	buf := make([]byte, f.Size())
	if _, err := f.ReadAt(buf, 0); err != nil && err != io.EOF {
		return nil, err
	}
	frames, err := decodeIndex(buf)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path+".idx", err)
	}
	return &SortedSegment{fs: fs, path: path, frames: frames}, nil
}

func cmpKey(t1, r1, t2, r2 string) int {
	if c := strings.Compare(t1, t2); c != 0 {
		return c
	}
	return strings.Compare(r1, r2)
}

// SortedIter yields the records of one table in a row range from a sorted
// segment, in (row, sequence) order.
type SortedIter struct {
	seg        *SortedSegment
	table      string
	start, end string
	next       int // index of the next frame to read
	last       int // one past the last frame that can hold matches
	buf        []Record
	pos        int
	err        error
}

// Range returns an iterator over the records of table with start <= row < end;
// an empty end means every row from start on.
func (s *SortedSegment) Range(table, start, end string) *SortedIter {
	it := &SortedIter{seg: s, table: table, start: start, end: end}
	// Frames are in key order, so those that can hold a match are contiguous:
	// from the first whose last key reaches (table, start) to the last whose first
	// key is below (table, end).
	it.next = sort.Search(len(s.frames), func(i int) bool {
		f := s.frames[i]
		return cmpKey(f.lastTable, f.lastRow, table, start) >= 0
	})
	it.last = sort.Search(len(s.frames), func(i int) bool {
		f := s.frames[i]
		if end == "" {
			return f.firstTable > table
		}
		return cmpKey(f.firstTable, f.firstRow, table, end) >= 0
	})
	return it
}

// Next returns the next matching record.
func (it *SortedIter) Next() (Record, bool) {
	for {
		for it.pos < len(it.buf) {
			r := it.buf[it.pos]
			it.pos++
			if r.Table == it.table && r.Row >= it.start && (it.end == "" || r.Row < it.end) {
				return r, true
			}
		}
		if it.err != nil || it.next >= it.last {
			return Record{}, false
		}
		f := it.seg.frames[it.next]
		it.next++
		file, err := it.seg.fs.Open(it.seg.path)
		if err != nil {
			it.err = err
			return Record{}, false
		}
		buf := make([]byte, f.length)
		_, err = file.ReadAt(buf, int64(f.offset))
		file.Close()
		if err != nil && err != io.EOF {
			it.err = err
			return Record{}, false
		}
		if len(buf) < frameHeaderSize {
			it.err = ErrCorrupt
			return Record{}, false
		}
		recs, derr := decodeFrame(binary.LittleEndian.Uint32(buf[0:]), buf[4:])
		if derr != nil {
			it.err = fmt.Errorf("%w: %s frame at %d: %v", ErrCorrupt, it.seg.path, f.offset, derr)
			return Record{}, false
		}
		it.buf, it.pos = recs, 0
	}
}

// Err returns the error that ended iteration, if any.
func (it *SortedIter) Err() error { return it.err }

// ---- recovering a range from a log directory -----------------------------------

// MarkSorted records that every segment of the log in dir has been sorted. A log
// is read through its sorted segments only when this marker lists every segment
// that exists.
func MarkSorted(fs gfs.FS, dir string, segments []string) error {
	sorted := append([]string(nil), segments...)
	sort.Strings(sorted)
	tmp := dir + "/" + SortedDir + "/" + doneFile + ".tmp"
	w, err := fs.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := io.WriteString(w, strings.Join(sorted, "\n")+"\n"); err != nil {
		w.Close()
		fs.Remove(tmp)
		return err
	}
	if err := w.Sync(); err != nil {
		w.Close()
		fs.Remove(tmp)
		return err
	}
	if err := w.Close(); err != nil {
		fs.Remove(tmp)
		return err
	}
	return fs.Rename(tmp, dir+"/"+SortedDir+"/"+doneFile)
}

// SortedSegmentPath is where the sorted copy of a segment goes.
func SortedSegmentPath(dir, segment string) string { return dir + "/" + SortedDir + "/" + segment }

// openAllSorted returns the sorted segments of a log, if the whole log has been
// sorted.
func openAllSorted(fs gfs.FS, dir string) ([]*SortedSegment, bool) {
	f, err := fs.Open(dir + "/" + SortedDir + "/" + doneFile)
	if err != nil {
		return nil, false
	}
	buf := make([]byte, f.Size())
	f.ReadAt(buf, 0)
	f.Close()
	done := map[string]bool{}
	for _, n := range strings.Fields(string(buf)) {
		done[n] = true
	}
	raw, err := ListSegments(fs, dir)
	if err != nil {
		return nil, false
	}
	var segs []*SortedSegment
	for _, n := range raw {
		if !done[n] {
			return nil, false
		}
		s, err := OpenSorted(fs, SortedSegmentPath(dir, n))
		if err != nil {
			return nil, false
		}
		segs = append(segs, s)
	}
	return segs, true
}

// IsSorted reports whether every segment of the log in dir has been sorted.
func IsSorted(fs gfs.FS, dir string) bool {
	_, ok := openAllSorted(fs, dir)
	return ok
}

// ReplayRange calls fn for each distinct record of table, for rows in
// [start, end) (an empty end means no upper bound), with a sequence number above
// after, in the log directory dir. It reports whether it read the log's sorted
// segments, in which case it touched only the part of each that holds the range
// and delivered records in (row, sequence) order; otherwise it read the whole log
// and delivered them in sequence order. Either order is the order of writes to
// any one row, which is all that matters.
func ReplayRange(fs gfs.FS, dir, table, start, end string, after uint64, fn func(Record) error) (sorted bool, err error) {
	if segs, ok := openAllSorted(fs, dir); ok {
		iters := make([]*SortedIter, len(segs))
		heads := make([]*Record, len(segs))
		for i, s := range segs {
			iters[i] = s.Range(table, start, end)
			if r, ok := iters[i].Next(); ok {
				heads[i] = &r
			}
		}
		var prev *Record
		for {
			best := -1
			for i, h := range heads {
				if h != nil && (best < 0 || recordLess(*h, *heads[best])) {
					best = i
				}
			}
			if best < 0 {
				break
			}
			r := *heads[best]
			if r, ok := iters[best].Next(); ok {
				heads[best] = &r
			} else {
				heads[best] = nil
			}
			// The same record can sit in two segments after a writer switch.
			if prev != nil && prev.Table == r.Table && prev.Row == r.Row && prev.Seq == r.Seq {
				continue
			}
			rr := r
			prev = &rr
			if r.Seq <= after {
				continue
			}
			if err := fn(r); err != nil {
				return true, err
			}
		}
		for _, it := range iters {
			if err := it.Err(); err != nil {
				return true, err
			}
		}
		return true, nil
	}
	return false, Replay(fs, dir, func(r Record) error {
		if r.Table != table || r.Seq <= after || r.Row < start || (end != "" && r.Row >= end) {
			return nil
		}
		return fn(r)
	})
}

// MaxSeq returns the highest sequence number in the log in dir.
func MaxSeq(fs gfs.FS, dir string) (uint64, error) {
	names, err := ListSegments(fs, dir)
	if err != nil {
		return 0, err
	}
	var max uint64
	for _, n := range names {
		res, err := ReadSegment(fs, dir+"/"+n)
		if err != nil {
			return 0, err
		}
		for _, r := range res.Records {
			if r.Seq > max {
				max = r.Seq
			}
		}
	}
	return max, nil
}

// RemoveLog deletes a log directory's files, sorted segments included.
func RemoveLog(fs gfs.FS, dir string) error {
	for _, d := range []string{dir + "/" + SortedDir, dir} {
		names, err := fs.List(d)
		if err != nil {
			return err
		}
		for _, n := range names {
			if err := fs.Remove(d + "/" + n); err != nil {
				return err
			}
		}
	}
	return nil
}

var _ = bytes.Equal
var _ = errors.New
