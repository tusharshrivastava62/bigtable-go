package commitlog

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"sort"
	"strconv"
	"strings"

	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
)

const segmentSuffix = ".log"

func segmentName(id uint64) string { return fmt.Sprintf("%010d%s", id, segmentSuffix) }

func parseSegmentName(name string) (uint64, bool) {
	if !strings.HasSuffix(name, segmentSuffix) {
		return 0, false
	}
	id, err := strconv.ParseUint(strings.TrimSuffix(name, segmentSuffix), 10, 64)
	return id, err == nil
}

// ListSegments returns the log segment files in dir, oldest first.
func ListSegments(fs gfs.FS, dir string) ([]string, error) {
	names, err := fs.List(dir)
	if err != nil {
		return nil, err
	}
	type seg struct {
		id   uint64
		name string
	}
	var segs []seg
	for _, n := range names {
		if id, ok := parseSegmentName(n); ok {
			segs = append(segs, seg{id, n})
		}
	}
	sort.Slice(segs, func(i, j int) bool { return segs[i].id < segs[j].id })
	out := make([]string, len(segs))
	for i, s := range segs {
		out[i] = s.name
	}
	return out, nil
}

// SegmentResult is what ReadSegment recovered from one file.
type SegmentResult struct {
	Records []Record
	// TornBytes is the size of an incomplete or damaged final frame that was
	// ignored. It is non-zero after a crash during a write.
	TornBytes int64
}

// ReadSegment reads every record of one segment file.
//
// A crash can leave the last frame incomplete, so a bad frame that runs to the
// end of the file, or a truncated frame no larger than the biggest possible
// batch, is reported through TornBytes and dropped. Such a frame was never
// acknowledged. A bad frame followed by more data means acknowledged data is
// damaged, and ReadSegment returns ErrCorrupt along with the records read
// before it.
func ReadSegment(fs gfs.FS, path string) (SegmentResult, error) {
	f, err := fs.Open(path)
	if err != nil {
		return SegmentResult{}, err
	}
	defer f.Close()
	return readSegmentFile(f, path)
}

func readSegmentFile(f gfs.ReadFile, path string) (SegmentResult, error) {
	var res SegmentResult
	size := f.Size()
	var off int64
	hdr := make([]byte, frameHeaderSize)
	for off < size {
		remaining := size - off
		if remaining < frameHeaderSize {
			res.TornBytes = remaining
			return res, nil
		}
		if _, err := f.ReadAt(hdr, off); err != nil && err != io.EOF {
			return res, err
		}
		sum := binary.LittleEndian.Uint32(hdr[0:])
		if crc32.Checksum(hdr[4:8], crcTable) != binary.LittleEndian.Uint32(hdr[8:]) {
			// A crash cuts a frame short but does not change what was written, so
			// a whole header that does not check out is damage.
			return res, fmt.Errorf("%w: %s at offset %d: damaged frame header", ErrCorrupt, path, off)
		}
		n := int64(binary.LittleEndian.Uint32(hdr[4:]))
		if n > maxBatchBytes {
			return res, fmt.Errorf("%w: %s at offset %d: frame length %d", ErrCorrupt, path, off, n)
		}
		end := off + frameHeaderSize + n
		if end > size {
			// The header is intact and promises more bytes than the file has: the
			// write was cut short. It was never acknowledged.
			res.TornBytes = remaining
			return res, nil
		}
		buf := make([]byte, 8+n)
		copy(buf, hdr[4:])
		if _, err := f.ReadAt(buf[8:], off+frameHeaderSize); err != nil && err != io.EOF {
			return res, err
		}
		recs, derr := decodeFrame(sum, buf)
		if derr != nil {
			if end == size {
				res.TornBytes = remaining
				return res, nil
			}
			return res, fmt.Errorf("%w: %s at offset %d: %v", ErrCorrupt, path, off, derr)
		}
		res.Records = append(res.Records, recs...)
		off = end
	}
	return res, nil
}

// decodeFrame verifies a frame's checksum (buf starts at the length field)
// and parses its records.
func decodeFrame(sum uint32, buf []byte) ([]Record, error) {
	if crc32.Checksum(buf, crcTable) != sum {
		return nil, fmt.Errorf("checksum mismatch")
	}
	return decodeFramePayload(buf[8:])
}

// Replay reads every segment in dir and calls fn for each distinct record in
// sequence order. Records written twice because the log switched writers
// (Section 6) are delivered once. It holds the whole log in memory; the
// recovery path in Section 6 sorts segments instead (see SortSegment).
func Replay(fs gfs.FS, dir string, fn func(Record) error) error {
	names, err := ListSegments(fs, dir)
	if err != nil {
		return err
	}
	var all []Record
	for _, n := range names {
		res, err := ReadSegment(fs, dir+"/"+n)
		if err != nil {
			return err
		}
		all = append(all, res.Records...)
	}
	sort.SliceStable(all, func(i, j int) bool { return all[i].Seq < all[j].Seq })
	for i, r := range all {
		if i > 0 && r.Seq == all[i-1].Seq {
			continue
		}
		if err := fn(r); err != nil {
			return err
		}
	}
	return nil
}
