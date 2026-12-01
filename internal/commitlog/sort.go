package commitlog

import (
	"sort"

	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
)

const sortedFrameRecords = 256

func recordLess(a, b Record) bool {
	if a.Table != b.Table {
		return a.Table < b.Table
	}
	if a.Row != b.Row {
		return a.Row < b.Row
	}
	return a.Seq < b.Seq
}

// SortSegment rewrites a segment with its records ordered by (table, row,
// sequence number) and returns how many records it wrote. This is the
// recovery step from Section 6: when a tablet server dies, its log holds
// mutations for many tablets interleaved, and having every new server read the
// whole log would repeat the work once per server. Sorting each segment (the
// paper uses 64MB segments, sorted in parallel by different servers) makes all
// the mutations of one tablet contiguous, so a recovering server reads them
// with one seek and a sequential scan.
//
// Records that appear twice because of a writer switch share a sequence number
// and are written once. The output is built under a temporary name and renamed
// into place.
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
	written := 0
	var batch [][]byte
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		_, err := w.Write(buildFrame(batch))
		batch = batch[:0]
		return err
	}
	for i, r := range recs {
		if i > 0 && recs[i-1].Table == r.Table && recs[i-1].Row == r.Row && recs[i-1].Seq == r.Seq {
			continue
		}
		enc, err := encodeRecord(r)
		if err != nil {
			return fail(err)
		}
		batch = append(batch, enc)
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
	return written, nil
}
