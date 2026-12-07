package commitlog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
)

func putCell(row string, i int) cell.Cell {
	return cell.Cell{
		Key:   cell.Key{Row: row, Family: "f", Qualifier: "q", Timestamp: int64(i), Kind: cell.KindPut},
		Value: []byte(fmt.Sprintf("value-%d", i)),
	}
}

func newLocal(t testing.TB) *gfs.Local {
	t.Helper()
	fs, err := gfs.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return fs
}

func openLog(t testing.TB, fs gfs.FS, opts Options) *Log {
	t.Helper()
	l, err := Open(fs, "log", opts)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func replayAll(t testing.TB, fs gfs.FS) []Record {
	t.Helper()
	var out []Record
	if err := Replay(fs, "log", func(r Record) error { out = append(out, r); return nil }); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestRecordRoundTrip(t *testing.T) {
	rec := Record{
		Seq: 42, Table: "webtable", Row: "com.cnn.www",
		Cells: []cell.Cell{
			putCell("com.cnn.www", 1),
			{Key: cell.Key{Row: "com.cnn.www", Family: "anchor", Qualifier: "x", Timestamp: 9, Kind: cell.KindDeleteColumn}},
		},
	}
	enc, err := encodeRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeRecord(enc)
	if err != nil {
		t.Fatal(err)
	}
	// A nil and an empty value are equivalent.
	if got.Cells[1].Value == nil {
		got.Cells[1].Value = nil
	}
	if !reflect.DeepEqual(got, rec) {
		t.Errorf("round trip:\n got %+v\nwant %+v", got, rec)
	}
}

func TestEncodeRejectsBadRecords(t *testing.T) {
	bad := []Record{
		{Table: "", Row: "r", Cells: []cell.Cell{putCell("r", 1)}},
		{Table: "t", Row: "r"},
		{Table: "t", Row: "r", Cells: []cell.Cell{putCell("other", 1)}},
		{Table: "t", Row: "r", Cells: []cell.Cell{{Key: cell.Key{Row: "r", Family: "f", Kind: cell.KindPut}, Value: make([]byte, maxRecordSize)}}},
	}
	for i, r := range bad {
		if _, err := encodeRecord(r); err == nil {
			t.Errorf("record %d should be rejected", i)
		}
	}
}

func TestAppendAndReplay(t *testing.T) {
	fs := newLocal(t)
	l := openLog(t, fs, Options{})
	for i := 1; i <= 50; i++ {
		row := fmt.Sprintf("row%02d", i%5)
		seq, err := l.Append("t1", row, []cell.Cell{putCell(row, i)})
		if err != nil {
			t.Fatal(err)
		}
		if seq != uint64(i) {
			t.Fatalf("seq = %d, want %d", seq, i)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	recs := replayAll(t, fs)
	if len(recs) != 50 {
		t.Fatalf("replayed %d records, want 50", len(recs))
	}
	for i, r := range recs {
		if r.Seq != uint64(i+1) || r.Table != "t1" || len(r.Cells) != 1 {
			t.Fatalf("record %d = %+v", i, r)
		}
	}
}

// Many concurrent appenders must share fsyncs: that is group commit.
func TestGroupCommitSharesSyncs(t *testing.T) {
	fs := newLocal(t)
	l := openLog(t, fs, Options{})
	const appenders, each = 64, 20
	var wg sync.WaitGroup
	for a := 0; a < appenders; a++ {
		wg.Add(1)
		go func(a int) {
			defer wg.Done()
			for i := 0; i < each; i++ {
				row := fmt.Sprintf("r%d", a)
				if _, err := l.Append("t", row, []cell.Cell{putCell(row, i)}); err != nil {
					t.Error(err)
					return
				}
			}
		}(a)
	}
	wg.Wait()
	records, syncs := l.Stats.Records.Load(), l.Stats.Syncs.Load()
	l.Close()
	t.Logf("%d records, %d syncs (%.1f records per sync)", records, syncs, float64(records)/float64(syncs))
	if records != appenders*each {
		t.Fatalf("records = %d", records)
	}
	if syncs*2 > records {
		t.Errorf("%d syncs for %d records: group commit is not batching", syncs, records)
	}
	recs := replayAll(t, fs)
	if len(recs) != appenders*each {
		t.Errorf("replayed %d records", len(recs))
	}
	seen := map[uint64]bool{}
	for _, r := range recs {
		if seen[r.Seq] {
			t.Fatalf("duplicate seq %d", r.Seq)
		}
		seen[r.Seq] = true
	}
}

// Within one row, replay order must match append order.
func TestSequenceOrderPerRow(t *testing.T) {
	fs := newLocal(t)
	l := openLog(t, fs, Options{})
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				l.Append("t", "shared", []cell.Cell{putCell("shared", w*1000+i)})
			}
		}(w)
	}
	wg.Wait()
	l.Close()
	recs := replayAll(t, fs)
	if !sort.SliceIsSorted(recs, func(i, j int) bool { return recs[i].Seq < recs[j].Seq }) {
		t.Error("replay is not in sequence order")
	}
}

func TestSegmentRolling(t *testing.T) {
	fs := newLocal(t)
	l := openLog(t, fs, Options{SegmentSize: 1024})
	for i := 0; i < 100; i++ {
		l.Append("t", "r", []cell.Cell{putCell("r", i)})
	}
	segs, _ := l.Segments()
	l.Close()
	if len(segs) < 5 {
		t.Errorf("only %d segments with a 1KB limit", len(segs))
	}
	if got := len(replayAll(t, fs)); got != 100 {
		t.Errorf("replayed %d records across segments, want 100", got)
	}
}

func TestReopenContinuesSequence(t *testing.T) {
	fs := newLocal(t)
	l := openLog(t, fs, Options{})
	for i := 0; i < 5; i++ {
		l.Append("t", "r", []cell.Cell{putCell("r", i)})
	}
	l.Close()
	l = openLog(t, fs, Options{})
	seq, err := l.Append("t", "r", []cell.Cell{putCell("r", 99)})
	l.Close()
	if err != nil || seq != 6 {
		t.Fatalf("seq after reopen = %d, %v; want 6", seq, err)
	}
	if got := len(replayAll(t, fs)); got != 6 {
		t.Errorf("replayed %d records, want 6", got)
	}
}

func TestAppendAfterClose(t *testing.T) {
	l := openLog(t, newLocal(t), Options{})
	l.Close()
	if _, err := l.Append("t", "r", []cell.Cell{putCell("r", 1)}); !errors.Is(err, ErrClosed) {
		t.Errorf("err = %v, want ErrClosed", err)
	}
	if err := l.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
}

// --- torn writes and corruption ---------------------------------------------

func writeTwoBatches(t *testing.T) (*gfs.Local, string) {
	t.Helper()
	fs := newLocal(t)
	l := openLog(t, fs, Options{})
	for i := 0; i < 10; i++ { // sequential appends, so ten separate frames
		l.Append("t", "r", []cell.Cell{putCell("r", i)})
	}
	l.Close()
	segs, _ := ListSegments(fs, "log")
	return fs, filepath.Join(fs.Root(), "log", segs[0])
}

func TestTornTailIsTolerated(t *testing.T) {
	fs, path := writeTwoBatches(t)
	data, _ := os.ReadFile(path)
	// Cut into the middle of the last frame, as a crash during a write would.
	if err := os.WriteFile(path, data[:len(data)-7], 0o644); err != nil {
		t.Fatal(err)
	}
	res, err := ReadSegment(fs, "log/"+filepath.Base(path))
	if err != nil {
		t.Fatalf("torn tail should be tolerated: %v", err)
	}
	if len(res.Records) != 9 || res.TornBytes == 0 {
		t.Errorf("got %d records, torn %d bytes; want 9 records and a torn tail", len(res.Records), res.TornBytes)
	}
}

func TestGarbageTailIsTolerated(t *testing.T) {
	fs, path := writeTwoBatches(t)
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	f.Write([]byte{1, 2, 3}) // partial header
	f.Close()
	res, err := ReadSegment(fs, "log/"+filepath.Base(path))
	if err != nil || len(res.Records) != 10 || res.TornBytes != 3 {
		t.Errorf("records=%d torn=%d err=%v", len(res.Records), res.TornBytes, err)
	}
}

func TestBadLastFrameChecksumIsTorn(t *testing.T) {
	fs, path := writeTwoBatches(t)
	data, _ := os.ReadFile(path)
	data[len(data)-1] ^= 0xff
	os.WriteFile(path, data, 0o644)
	res, err := ReadSegment(fs, "log/"+filepath.Base(path))
	if err != nil || len(res.Records) != 9 {
		t.Errorf("records=%d err=%v", len(res.Records), err)
	}
}

// Damage to an acknowledged frame in the middle of a segment must not be
// mistaken for a torn tail.
func TestMidSegmentCorruptionIsAnError(t *testing.T) {
	fs, path := writeTwoBatches(t)
	data, _ := os.ReadFile(path)
	data[frameHeaderSize+10] ^= 0xff // inside the first frame
	os.WriteFile(path, data, 0o644)
	res, err := ReadSegment(fs, "log/"+filepath.Base(path))
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
	if len(res.Records) != 0 {
		t.Errorf("returned %d records past the corruption", len(res.Records))
	}
	if _, err := Open(fs, "log", Options{}); !errors.Is(err, ErrCorrupt) {
		t.Errorf("Open on a corrupt log: err = %v", err)
	}
}

// A flipped bit in the length of a frame in the middle of a segment makes the
// frame claim more bytes than the file has, which looks like an incomplete frame
// at the end. It is damage to acknowledged data and must not be dropped as a
// torn tail along with every frame after it.
func TestDamagedLengthInTheMiddleIsNotATornTail(t *testing.T) {
	fs, path := writeTwoBatches(t)
	data, _ := os.ReadFile(path)
	data[5] ^= 0x40 // the second byte of the first frame's length
	os.WriteFile(path, data, 0o644)
	res, err := ReadSegment(fs, "log/"+filepath.Base(path))
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, torn bytes %d, %d records; want ErrCorrupt", err, res.TornBytes, len(res.Records))
	}
}

// A genuine torn tail, cut anywhere inside the last frame, is still dropped
// quietly: it was never acknowledged.
func TestTornTailAtEveryCutIsDropped(t *testing.T) {
	fs, path := writeTwoBatches(t)
	data, _ := os.ReadFile(path)
	// Find where the last frame starts.
	last := 0
	for off := 0; off < len(data); {
		last = off
		off += int(binary.LittleEndian.Uint32(data[off+4:])) + frameHeaderSize
	}
	for cut := last + 1; cut < len(data); cut++ {
		os.WriteFile(path, data[:cut], 0o644)
		res, err := ReadSegment(fs, "log/"+filepath.Base(path))
		if err != nil {
			t.Fatalf("cut at %d of %d: %v", cut, len(data), err)
		}
		if len(res.Records) != 9 || res.TornBytes != int64(cut-last) {
			t.Fatalf("cut at %d: %d records, %d torn bytes; want 9 and %d", cut, len(res.Records), res.TornBytes, cut-last)
		}
	}
}

func TestOpenAfterCrashKeepsNewWritesApart(t *testing.T) {
	fs, path := writeTwoBatches(t)
	data, _ := os.ReadFile(path)
	os.WriteFile(path, data[:len(data)-5], 0o644) // torn tail in the old segment
	l := openLog(t, fs, Options{})
	seq, err := l.Append("t", "r", []cell.Cell{putCell("r", 100)})
	l.Close()
	if err != nil || seq != 10 { // nine records survived, so the next is 10
		t.Fatalf("seq = %d, err = %v", seq, err)
	}
	recs := replayAll(t, fs)
	if len(recs) != 10 || recs[9].Cells[0].Key.Timestamp != 100 {
		t.Errorf("replay after crash: %d records", len(recs))
	}
}

// --- dual log writers --------------------------------------------------------

// faultFS wraps files so tests can stall or fail syncs on selected files.
type faultFS struct {
	gfs.FS
	mu    sync.Mutex
	opens int
	// delay and fail are keyed by the order in which append files are opened.
	delay map[int]time.Duration
	fail  map[int]bool
	// failAll makes every file fail, as a disk that has gone away does.
	failAll bool
}

func (f *faultFS) OpenAppend(name string) (gfs.WriteFile, error) {
	file, err := f.FS.OpenAppend(name)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	n := f.opens
	f.opens++
	d, fail := f.delay[n], f.fail[n] || f.failAll
	f.mu.Unlock()
	return &faultFile{WriteFile: file, delay: d, fail: fail}, nil
}

type faultFile struct {
	gfs.WriteFile
	delay time.Duration
	fail  bool
}

func (f *faultFile) Sync() error {
	if f.delay > 0 {
		time.Sleep(f.delay)
	}
	if f.fail {
		return errors.New("injected sync failure")
	}
	return f.WriteFile.Sync()
}

func TestSlowWriterTriggersSwitch(t *testing.T) {
	base := newLocal(t)
	fs := &faultFS{FS: base, delay: map[int]time.Duration{0: 1500 * time.Millisecond}}
	l := openLog(t, fs, Options{SwitchTimeout: 100 * time.Millisecond})

	start := time.Now()
	if _, err := l.Append("t", "r", []cell.Cell{putCell("r", 1)}); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("append took %v; the switch to the second writer should avoid the 1.5s stall", took)
	}
	if l.Stats.Switches.Load() != 1 {
		t.Errorf("switches = %d, want 1", l.Stats.Switches.Load())
	}
	// New appends keep using the healthy writer without waiting.
	start = time.Now()
	for i := 2; i <= 5; i++ {
		if _, err := l.Append("t", "r", []cell.Cell{putCell("r", i)}); err != nil {
			t.Fatal(err)
		}
	}
	if took := time.Since(start); took > 500*time.Millisecond {
		t.Errorf("later appends took %v", took)
	}
	l.Close() // waits for the stalled writer to finish

	// The first record was written to both files, so reading the raw segments
	// shows a duplicate, and Replay removes it.
	names, _ := ListSegments(base, "log")
	raw := 0
	for _, n := range names {
		res, err := ReadSegment(base, "log/"+n)
		if err != nil {
			t.Fatal(err)
		}
		raw += len(res.Records)
	}
	if raw != 6 {
		t.Errorf("raw records across segments = %d, want 6 (5 + one duplicate)", raw)
	}
	recs := replayAll(t, base)
	if len(recs) != 5 {
		t.Fatalf("replay returned %d records, want 5 after dedup", len(recs))
	}
	for i, r := range recs {
		if r.Seq != uint64(i+1) {
			t.Errorf("record %d has seq %d", i, r.Seq)
		}
	}
}

func TestWriterErrorFailsOverToOtherWriter(t *testing.T) {
	base := newLocal(t)
	fs := &faultFS{FS: base, fail: map[int]bool{0: true}}
	l := openLog(t, fs, Options{})
	for i := 1; i <= 3; i++ {
		if _, err := l.Append("t", "r", []cell.Cell{putCell("r", i)}); err != nil {
			t.Fatalf("append %d should succeed on the healthy writer: %v", i, err)
		}
	}
	l.Close()
	if got := len(replayAll(t, base)); got < 3 {
		t.Errorf("only %d records durable, want 3", got)
	}
}

func TestBothWritersFailing(t *testing.T) {
	base := newLocal(t)
	fs := &faultFS{FS: base, failAll: true}
	l := openLog(t, fs, Options{})
	if _, err := l.Append("t", "r", []cell.Cell{putCell("r", 1)}); !errors.Is(err, ErrFailed) {
		t.Errorf("err = %v, want ErrFailed", err)
	}
	// While the disk keeps failing, no record is acknowledged.
	if _, err := l.Append("t", "r", []cell.Cell{putCell("r", 2)}); !errors.Is(err, ErrFailed) {
		t.Errorf("second append err = %v, want ErrFailed", err)
	}
	l.Close()
}

// A writer whose file failed starts a new segment instead of staying out of
// service for good, so a log that lost both writers to a passing fault works
// again, and what was acknowledged in the meantime is durable.
func TestLogRecoversAfterBothWritersFail(t *testing.T) {
	base := newLocal(t)
	fs := &faultFS{FS: base, fail: map[int]bool{0: true, 1: true}}
	l := openLog(t, fs, Options{})
	acked := 0
	deadline := time.Now().Add(5 * time.Second)
	for i := 1; acked < 20 && time.Now().Before(deadline); i++ {
		if _, err := l.Append("t", "r", []cell.Cell{putCell("r", i)}); err == nil {
			acked++
		} else if !errors.Is(err, ErrFailed) {
			t.Fatalf("append %d: %v", i, err)
		} else {
			time.Sleep(5 * time.Millisecond)
		}
	}
	if acked < 20 {
		t.Fatalf("the log never recovered: %d appends acknowledged", acked)
	}
	l.Close()
	if got := len(replayAll(t, base)); got < acked {
		t.Errorf("%d records durable, %d acknowledged", got, acked)
	}
}

// --- sorting -----------------------------------------------------------------

func TestSortSegment(t *testing.T) {
	fs := newLocal(t)
	l := openLog(t, fs, Options{})
	tables := []string{"b", "a"}
	rows := []string{"r2", "r1", "r3"}
	for i := 0; i < 60; i++ {
		l.Append(tables[i%2], rows[i%3], []cell.Cell{putCell(rows[i%3], i)})
	}
	l.Close()
	segs, _ := ListSegments(fs, "log")
	n, err := SortSegment(fs, "log/"+segs[0], "sorted/"+segs[0])
	if err != nil || n != 60 {
		t.Fatalf("SortSegment = %d, %v", n, err)
	}
	res, err := ReadSegment(fs, "sorted/"+segs[0])
	if err != nil {
		t.Fatal(err)
	}
	if !sort.SliceIsSorted(res.Records, func(i, j int) bool { return recordLess(res.Records[i], res.Records[j]) }) {
		t.Error("output is not sorted by (table, row, seq)")
	}
	// All of one (table, row) is contiguous.
	seen := map[string]bool{}
	last := ""
	for _, r := range res.Records {
		key := r.Table + "/" + r.Row
		if key != last {
			if seen[key] {
				t.Fatalf("%s appears in two separate runs", key)
			}
			seen[key] = true
			last = key
		}
	}
}

func TestSortSegmentDropsDuplicates(t *testing.T) {
	base := newLocal(t)
	fs := &faultFS{FS: base, delay: map[int]time.Duration{0: 600 * time.Millisecond}}
	l := openLog(t, fs, Options{SwitchTimeout: 50 * time.Millisecond})
	l.Append("t", "r", []cell.Cell{putCell("r", 1)})
	l.Close()
	segs, _ := ListSegments(base, "log")
	total := 0
	for _, s := range segs {
		n, err := SortSegment(base, "log/"+s, "sorted/"+s)
		if err != nil {
			t.Fatal(err)
		}
		total += n
	}
	if len(segs) != 2 || total != 2 {
		t.Fatalf("segments=%d records=%d; the stalled writer should leave one copy in each file", len(segs), total)
	}
}

func TestSortSegmentLeavesNoTempFile(t *testing.T) {
	fs := newLocal(t)
	l := openLog(t, fs, Options{})
	l.Append("t", "r", []cell.Cell{putCell("r", 1)})
	l.Close()
	segs, _ := ListSegments(fs, "log")
	SortSegment(fs, "log/"+segs[0], "sorted/out.log")
	if _, err := fs.Open("sorted/out.log.tmp"); !errors.Is(err, gfs.ErrNotExist) {
		t.Error("temp file left behind")
	}
}

func FuzzDecodeFrame(f *testing.F) {
	enc, _ := encodeRecord(Record{Seq: 1, Table: "t", Row: "r", Cells: []cell.Cell{putCell("r", 1)}})
	frame := buildFrame([][]byte{enc, enc})
	f.Add(frame)
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, b []byte) {
		if len(b) < frameHeaderSize {
			return
		}
		// Whatever the bytes are, decoding must not panic.
		decodeFrame(uint32(b[0])|uint32(b[1])<<8|uint32(b[2])<<16|uint32(b[3])<<24, b[4:])
		decodeFramePayload(b[frameHeaderSize:])
		decodeRecord(b)
	})
}

func BenchmarkAppendGroupCommit(b *testing.B) {
	for _, noSync := range []bool{false, true} {
		b.Run(fmt.Sprintf("nosync=%v", noSync), func(b *testing.B) {
			fs := newLocal(b)
			l, _ := Open(fs, "log", Options{NoSync: noSync})
			defer l.Close()
			var n atomic.Int64
			val := make([]byte, 1000)
			b.SetBytes(1000)
			b.SetParallelism(16)
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					i := n.Add(1)
					row := fmt.Sprintf("row%d", i)
					l.Append("t", row, []cell.Cell{{
						Key:   cell.Key{Row: row, Family: "f", Qualifier: "q", Timestamp: 1, Kind: cell.KindPut},
						Value: val,
					}})
				}
			})
		})
	}
}
