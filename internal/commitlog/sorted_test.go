package commitlog

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
)

// writeMixedLog fills a log with records of several tables and many rows, as a
// tablet server's shared log would hold, across many small segments.
func writeMixedLog(t *testing.T, fs gfs.FS, n int) []Record {
	t.Helper()
	return writeMixedLogWith(t, fs, n, Options{SegmentSize: 2048})
}

func writeMixedLogWith(t *testing.T, fs gfs.FS, n int, opts Options) []Record {
	t.Helper()
	l := openLog(t, fs, opts)
	rnd := rand.New(rand.NewSource(11))
	tables := []string{"alpha", "beta", "gamma"}
	var all []Record
	for i := 0; i < n; i++ {
		table := tables[rnd.Intn(len(tables))]
		row := fmt.Sprintf("row%04d", rnd.Intn(300))
		seq, err := l.Append(table, row, []cell.Cell{putCell(row, i)})
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, Record{Seq: seq, Table: table, Row: row})
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	return all
}

func sortAll(t *testing.T, fs gfs.FS) []string {
	t.Helper()
	segs, err := ListSegments(fs, "log")
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range segs {
		if _, err := SortSegment(fs, "log/"+s, SortedSegmentPath("log", s)); err != nil {
			t.Fatal(err)
		}
	}
	if err := MarkSorted(fs, "log", segs); err != nil {
		t.Fatal(err)
	}
	return segs
}

func collect(t *testing.T, fs gfs.FS, table, start, end string, after uint64) (recs []Record, sorted bool) {
	t.Helper()
	sorted, err := ReplayRange(fs, "log", table, start, end, after, func(r Record) error {
		recs = append(recs, Record{Seq: r.Seq, Table: r.Table, Row: r.Row})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return recs, sorted
}

func expected(all []Record, table, start, end string, after uint64) []Record {
	var out []Record
	for _, r := range all {
		if r.Table == table && r.Row >= start && (end == "" || r.Row < end) && r.Seq > after {
			out = append(out, r)
		}
	}
	sort.Slice(out, func(i, j int) bool { return recordLess(out[i], out[j]) })
	return out
}

// Reading a range through the sorted segments must give exactly the records a
// brute-force filter over the whole log gives.
func TestSortedRangeReadsMatchAFilterOverTheWholeLog(t *testing.T) {
	fs := newLocal(t)
	all := writeMixedLog(t, fs, 1500)
	if segs := sortAll(t, fs); len(segs) < 10 {
		t.Fatalf("only %d segments; the test needs many", len(segs))
	}
	rnd := rand.New(rand.NewSource(5))
	for trial := 0; trial < 120; trial++ {
		table := []string{"alpha", "beta", "gamma", "delta"}[rnd.Intn(4)]
		a, b := rnd.Intn(310), rnd.Intn(310)
		if a > b {
			a, b = b, a
		}
		start, end := fmt.Sprintf("row%04d", a), fmt.Sprintf("row%04d", b)
		if rnd.Intn(5) == 0 {
			end = ""
		}
		if rnd.Intn(5) == 0 {
			start = ""
		}
		after := uint64(rnd.Intn(1000))
		got, sorted := collect(t, fs, table, start, end, after)
		if !sorted {
			t.Fatal("a fully sorted log was read the slow way")
		}
		want := expected(all, table, start, end, after)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s [%q,%q) after %d: got %d records, want %d", table, start, end, after, len(got), len(want))
		}
	}
}

// A narrow range must touch only the frames that can hold it: that is the point
// of sorting.
func TestSortedRangeReadsOnlyTheFramesItNeeds(t *testing.T) {
	fs := newLocal(t)
	// One large segment, as in the paper's 64MB ones, so a segment holds many
	// frames and a range can skip most of them.
	writeMixedLogWith(t, fs, 20000, Options{NoSync: true})
	segs := sortAll(t, fs)
	totalFrames, touched := 0, 0
	for _, s := range segs {
		seg, err := OpenSorted(fs, SortedSegmentPath("log", s))
		if err != nil {
			t.Fatal(err)
		}
		totalFrames += len(seg.frames)
		it := seg.Range("beta", "row0100", "row0110")
		touched += it.last - it.next
	}
	if totalFrames < 40 {
		t.Fatalf("only %d frames in the log", totalFrames)
	}
	if touched*10 > totalFrames {
		t.Errorf("a range of 10 rows out of 300 touches %d of %d frames", touched, totalFrames)
	}
	t.Logf("a 10-row range touches %d of %d frames", touched, totalFrames)
}

func TestFallsBackWhenTheLogIsNotFullySorted(t *testing.T) {
	fs := newLocal(t)
	all := writeMixedLog(t, fs, 400)
	segs, _ := ListSegments(fs, "log")
	// Sort all but one segment and say so.
	for _, s := range segs[:len(segs)-1] {
		SortSegment(fs, "log/"+s, SortedSegmentPath("log", s))
	}
	MarkSorted(fs, "log", segs[:len(segs)-1])
	got, sorted := collect(t, fs, "alpha", "", "", 0)
	if sorted {
		t.Error("used sorted segments although one segment was not sorted")
	}
	if want := expected(all, "alpha", "", "", 0); len(got) != len(want) {
		t.Errorf("fallback returned %d records, want %d", len(got), len(want))
	}
	// And with no marker at all.
	fs2 := newLocal(t)
	writeMixedLog(t, fs2, 100)
	if _, sorted := collect(t, fs2, "alpha", "", "", 0); sorted {
		t.Error("an unsorted log was read as sorted")
	}
}

func TestFallsBackWhenAnIndexIsDamaged(t *testing.T) {
	fs := newLocal(t)
	all := writeMixedLog(t, fs, 400)
	segs := sortAll(t, fs)
	idx := filepath.Join(fs.Root(), "log", SortedDir, segs[0]+".idx")
	data, _ := os.ReadFile(idx)
	data[len(data)/2] ^= 0xff
	os.WriteFile(idx, data, 0o644)
	if _, err := OpenSorted(fs, SortedSegmentPath("log", segs[0])); err == nil {
		t.Error("a damaged index was accepted")
	}
	got, sorted := collect(t, fs, "beta", "", "", 0)
	if sorted {
		t.Error("used a log whose index is damaged")
	}
	if want := expected(all, "beta", "", "", 0); len(got) != len(want) {
		t.Errorf("fallback returned %d records, want %d", len(got), len(want))
	}
}

// A record written to both files after a writer switch sits in two segments and
// must be replayed once.
func TestDuplicatesAcrossSortedSegmentsAreDropped(t *testing.T) {
	base := newLocal(t)
	fs := &faultFS{FS: base, delay: map[int]time.Duration{0: 400 * time.Millisecond}}
	l := openLog(t, fs, Options{SwitchTimeout: 40 * time.Millisecond})
	for i := 0; i < 6; i++ {
		l.Append("t", "r", []cell.Cell{putCell("r", i)})
	}
	l.Close()
	segs := sortAll(t, base)
	if len(segs) != 2 {
		t.Fatalf("expected the stalled writer to leave two segments, got %d", len(segs))
	}
	got, _ := collect(t, base, "t", "", "", 0)
	if len(got) != 6 {
		t.Errorf("replayed %d records, want 6 after removing the duplicate", len(got))
	}
	for i, r := range got {
		if r.Seq != uint64(i+1) {
			t.Errorf("record %d has sequence %d", i, r.Seq)
		}
	}
}

// ---- trimming ------------------------------------------------------------------------

func TestTrimToRemovesOnlyFullyFlushedClosedSegments(t *testing.T) {
	fs := newLocal(t)
	l := openLog(t, fs, Options{SegmentSize: 1024})
	var seqs []uint64
	for i := 0; i < 120; i++ {
		s, err := l.Append("t", fmt.Sprintf("r%d", i), []cell.Cell{putCell(fmt.Sprintf("r%d", i), i)})
		if err != nil {
			t.Fatal(err)
		}
		seqs = append(seqs, s)
	}
	before, _ := l.Segments()
	if len(before) < 6 {
		t.Fatalf("only %d segments", len(before))
	}
	// Records up to 60 are flushed everywhere.
	removed, err := l.TrimTo(60)
	if err != nil {
		t.Fatal(err)
	}
	if len(removed) == 0 {
		t.Fatal("nothing was trimmed")
	}
	after, _ := l.Segments()
	if len(after) != len(before)-len(removed) {
		t.Errorf("%d segments before, %d removed, %d after", len(before), len(removed), len(after))
	}
	// Everything above the redo point is still readable, and appends continue.
	var left []uint64
	Replay(fs, "log", func(r Record) error { left = append(left, r.Seq); return nil })
	have := map[uint64]bool{}
	for _, s := range left {
		have[s] = true
	}
	for _, s := range seqs {
		if s > 60 && !have[s] {
			t.Fatalf("record %d above the redo point was trimmed away", s)
		}
	}
	if _, err := l.Append("t", "later", []cell.Cell{putCell("later", 1)}); err != nil {
		t.Fatal(err)
	}
	// Trimming again with the same point removes nothing more.
	if again, _ := l.TrimTo(60); len(again) != 0 {
		t.Errorf("trimmed %v a second time", again)
	}
	l.Close()

	// After a restart the log knows its old segments again, from their contents.
	l = openLog(t, fs, Options{SegmentSize: 1024})
	defer l.Close()
	removed2, _ := l.TrimTo(1 << 40)
	if len(removed2) == 0 {
		t.Error("a reopened log did not know its old segments")
	}
}

func TestTrimNeverTouchesTheSegmentBeingWritten(t *testing.T) {
	fs := newLocal(t)
	l := openLog(t, fs, Options{})
	for i := 0; i < 10; i++ {
		l.Append("t", "r", []cell.Cell{putCell("r", i)})
	}
	if removed, _ := l.TrimTo(1 << 40); len(removed) != 0 {
		t.Errorf("trimmed the live segment: %v", removed)
	}
	if got := len(replayAll(t, fs)); got != 10 {
		t.Errorf("%d records left", got)
	}
	l.Close()
}

func TestMaxSeqAndRemoveLog(t *testing.T) {
	fs := newLocal(t)
	writeMixedLog(t, fs, 200)
	sortAll(t, fs)
	if m, err := MaxSeq(fs, "log"); err != nil || m != 200 {
		t.Errorf("MaxSeq = %d, %v", m, err)
	}
	if err := RemoveLog(fs, "log"); err != nil {
		t.Fatal(err)
	}
	if segs, _ := ListSegments(fs, "log"); len(segs) != 0 {
		t.Errorf("segments left: %v", segs)
	}
	if names, _ := fs.List("log/" + SortedDir); len(names) != 0 {
		t.Errorf("sorted files left: %v", names)
	}
	if m, _ := MaxSeq(fs, "log"); m != 0 {
		t.Errorf("MaxSeq of a removed log = %d", m)
	}
}

func FuzzDecodeIndex(f *testing.F) {
	f.Add(encodeIndex([]frameRef{{offset: 0, length: 100, count: 3, firstTable: "a", firstRow: "r", lastTable: "b", lastRow: "z"}}))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, b []byte) { decodeIndex(b) })
}
