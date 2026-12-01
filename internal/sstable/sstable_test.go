package sstable

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
)

type testEntry struct{ key, val []byte }

// build writes entries to an SSTable on a temp-dir file system and returns the
// file system and file name.
func build(t testing.TB, entries []testEntry, opts WriterOptions) (*gfs.Local, string) {
	t.Helper()
	fs, err := gfs.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	w, err := NewWriter(fs, "t.sst", opts)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if err := w.Add(e.key, e.val); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	return fs, "t.sst"
}

func open(t testing.TB, fs gfs.FS, name string) *Reader {
	t.Helper()
	f, err := fs.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	r, err := Open(f)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

func putKey(row string, col int, ts int64) []byte {
	return cell.Key{
		Row: row, Family: "f", Qualifier: fmt.Sprintf("q%03d", col),
		Timestamp: ts, Kind: cell.KindPut,
	}.Encode()
}

// genEntries returns n rows with 3 columns each, in key order.
func genEntries(n int, valSize int) []testEntry {
	r := rand.New(rand.NewSource(7))
	var out []testEntry
	for i := 0; i < n; i++ {
		row := fmt.Sprintf("row%06d", i)
		for c := 0; c < 3; c++ {
			v := make([]byte, valSize)
			r.Read(v)
			out = append(out, testEntry{putKey(row, c, 100), v})
		}
	}
	return out
}

func TestRoundTripMultiBlock(t *testing.T) {
	entries := genEntries(2000, 100)
	fs, name := build(t, entries, WriterOptions{BlockSize: 4096})
	r := open(t, fs, name)
	if r.NumBlocks() < 10 {
		t.Fatalf("expected many blocks, got %d", r.NumBlocks())
	}
	if r.NumEntries() != uint64(len(entries)) {
		t.Errorf("NumEntries = %d, want %d", r.NumEntries(), len(entries))
	}
	it := r.NewIterator()
	it.Seek(nil)
	for i, e := range entries {
		if !it.Valid() {
			t.Fatalf("iterator ended early at %d: %v", i, it.Err())
		}
		if !bytes.Equal(it.Key(), e.key) || !bytes.Equal(it.Value(), e.val) {
			t.Fatalf("entry %d mismatch", i)
		}
		it.Next()
	}
	if it.Valid() || it.Err() != nil {
		t.Errorf("expected clean end, valid=%v err=%v", it.Valid(), it.Err())
	}
	if !bytes.Equal(r.Smallest(), entries[0].key) || !bytes.Equal(r.Largest(), entries[len(entries)-1].key) {
		t.Error("Smallest/Largest wrong")
	}
}

func TestSeek(t *testing.T) {
	entries := genEntries(500, 50)
	fs, name := build(t, entries, WriterOptions{BlockSize: 1024})
	r := open(t, fs, name)
	it := r.NewIterator()

	for _, i := range []int{0, 1, 2, 3, 250, 777, len(entries) - 1} {
		it.Seek(entries[i].key)
		if !it.Valid() || !bytes.Equal(it.Key(), entries[i].key) {
			t.Fatalf("Seek to existing key %d failed", i)
		}
	}
	// A key between two entries lands on the next one.
	between := putKey("row000010", 1, 99) // older version sorts after ts=100
	it.Seek(between)
	want := putKey("row000010", 2, 100)
	if !it.Valid() || !bytes.Equal(it.Key(), want) {
		t.Errorf("Seek between keys: got %x want %x", it.Key(), want)
	}
	// Past the end.
	it.Seek(cell.RowEnd("row999999"))
	if it.Valid() || it.Err() != nil {
		t.Error("Seek past the end should be invalid without error")
	}
}

func TestRowRangeScan(t *testing.T) {
	entries := genEntries(300, 40)
	fs, name := build(t, entries, WriterOptions{BlockSize: 512})
	r := open(t, fs, name)
	it := r.NewIterator()
	row := "row000123"
	n := 0
	for it.Seek(cell.RowPrefix(row)); it.Valid() && bytes.Compare(it.Key(), cell.RowEnd(row)) < 0; it.Next() {
		n++
	}
	if n != 3 {
		t.Errorf("row scan returned %d cells, want 3", n)
	}
}

func TestVersionsNewestFirst(t *testing.T) {
	var es []testEntry
	for _, ts := range []int64{9, 5, 1} { // already in key order: newest first
		es = append(es, testEntry{putKey("r", 0, ts), []byte{byte(ts)}})
	}
	fs, name := build(t, es, WriterOptions{})
	it := open(t, fs, name).NewIterator()
	var got []int64
	for it.Seek(cell.RowPrefix("r")); it.Valid(); it.Next() {
		k, _ := cell.DecodeKey(it.Key())
		got = append(got, k.Timestamp)
	}
	if fmt.Sprint(got) != "[9 5 1]" {
		t.Errorf("versions = %v, want newest first", got)
	}
}

func TestEmptySSTable(t *testing.T) {
	fs, name := build(t, nil, WriterOptions{})
	r := open(t, fs, name)
	it := r.NewIterator()
	it.Seek(nil)
	if it.Valid() || it.Err() != nil || r.Smallest() != nil || r.Largest() != nil {
		t.Error("empty SSTable should have no entries")
	}
}

func TestWriterRejectsBadInput(t *testing.T) {
	fs, _ := gfs.NewLocal(t.TempDir())
	w, _ := NewWriter(fs, "x.sst", WriterOptions{})
	if err := w.Add(putKey("b", 0, 1), nil); err != nil {
		t.Fatal(err)
	}
	if err := w.Add(putKey("a", 0, 1), nil); !errors.Is(err, ErrKeyOrder) {
		t.Errorf("out-of-order add: err = %v", err)
	}
	if err := w.Add(putKey("b", 0, 1), nil); !errors.Is(err, ErrKeyOrder) {
		t.Errorf("duplicate add: err = %v", err)
	}
	if err := w.Add([]byte("not a key"), nil); err == nil {
		t.Error("malformed key should be rejected")
	}
	w.Abort()
	if _, err := fs.Open("x.sst"); !errors.Is(err, gfs.ErrNotExist) {
		t.Error("aborted SSTable must not appear under its final name")
	}
	if _, err := fs.Open("x.sst.tmp"); !errors.Is(err, gfs.ErrNotExist) {
		t.Error("aborted SSTable must remove its temp file")
	}
}

func TestFinishLeavesNoTempFile(t *testing.T) {
	fs, name := build(t, genEntries(10, 10), WriterOptions{})
	if _, err := fs.Open(name + ".tmp"); !errors.Is(err, gfs.ErrNotExist) {
		t.Error("temp file should be renamed away")
	}
}

func TestBloomNoFalseNegatives(t *testing.T) {
	entries := genEntries(5000, 20)
	fs, name := build(t, entries, WriterOptions{})
	r := open(t, fs, name)
	for i := 0; i < 5000; i++ {
		row := fmt.Sprintf("row%06d", i)
		if !r.MayContainRow(row) {
			t.Fatalf("false negative for row %s", row)
		}
		if !r.MayContainColumn(row, "f", "q001") {
			t.Fatalf("false negative for column of %s", row)
		}
	}
}

func TestBloomFalsePositiveRate(t *testing.T) {
	entries := genEntries(5000, 20)
	fs, name := build(t, entries, WriterOptions{BloomFalsePositiveRate: 0.01})
	r := open(t, fs, name)
	fp := 0
	const probes = 20000
	for i := 0; i < probes; i++ {
		if r.MayContainRow(fmt.Sprintf("absent%07d", i)) {
			fp++
		}
	}
	rate := float64(fp) / probes
	t.Logf("row false-positive rate: %.4f", rate)
	if rate > 0.03 {
		t.Errorf("false-positive rate %.4f is well above the 1%% target", rate)
	}
	if got := r.Stats.BloomNegatives.Load(); got != int64(probes-fp) {
		t.Errorf("BloomNegatives = %d, want %d", got, probes-fp)
	}
}

func TestBloomAccountsForRowAndFamilyDeletes(t *testing.T) {
	// The SSTable holds only deletions. A read of a column the deletions
	// cover must not be skipped.
	es := []testEntry{
		{cell.Key{Row: "gone", Timestamp: 5, Kind: cell.KindDeleteRow}.Encode(), nil},
		{cell.Key{Row: "half", Family: "f", Timestamp: 5, Kind: cell.KindDeleteFamily}.Encode(), nil},
	}
	fs, name := build(t, es, WriterOptions{})
	r := open(t, fs, name)
	if !r.MayContainColumn("gone", "f", "anything") {
		t.Error("row delete must make every column of the row a possible match")
	}
	if !r.MayContainColumn("half", "f", "anything") {
		t.Error("family delete must make every column in the family a possible match")
	}
}

func TestBloomDisabled(t *testing.T) {
	fs, name := build(t, genEntries(10, 10), WriterOptions{BloomFalsePositiveRate: -1})
	r := open(t, fs, name)
	if r.HasBloomFilter() || !r.MayContainRow("definitely-absent") {
		t.Error("without a filter every row is a possible match")
	}
}

func TestBloomSavesBlockReads(t *testing.T) {
	entries := genEntries(2000, 100)
	fs, name := build(t, entries, WriterOptions{BlockSize: 4096})
	r := open(t, fs, name)
	it := r.NewIterator()
	lookups := 0
	for i := 0; i < 1000; i++ {
		row := fmt.Sprintf("miss%06d", i)
		if r.MayContainRow(row) { // a false positive pays for the block read
			it.Seek(cell.RowPrefix(row))
		}
		lookups++
	}
	if reads := r.Stats.BlockReads.Load(); reads > int64(lookups)/20 {
		t.Errorf("%d block reads for %d absent-row lookups; the filter is not helping", reads, lookups)
	}
}

// Flip each byte region of a valid file and check that the damage is detected,
// either at Open or when the affected block is read.
func TestCorruptionIsDetected(t *testing.T) {
	entries := genEntries(400, 60)
	fs, name := build(t, entries, WriterOptions{BlockSize: 2048})
	path := filepath.Join(fs.Root(), name)
	orig, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	rnd := rand.New(rand.NewSource(3))
	for trial := 0; trial < 200; trial++ {
		bad := append([]byte(nil), orig...)
		pos := rnd.Intn(len(bad))
		bad[pos] ^= 1 << uint(rnd.Intn(8))
		detected := scanAll(bad) != nil
		if !detected {
			t.Fatalf("flipping a bit at offset %d of %d went undetected", pos, len(bad))
		}
	}
}

// scanAll opens an SSTable image and reads every entry, returning any error.
func scanAll(image []byte) error {
	r, err := Open(memFile{bytes.NewReader(image), int64(len(image))})
	if err != nil {
		return err
	}
	// Exercise the Bloom filter too: a corrupt one must not panic.
	r.MayContainRow("row000001")
	r.MayContainColumn("row000001", "f", "q001")
	it := r.NewIterator()
	for it.Seek(nil); it.Valid(); it.Next() {
	}
	return it.Err()
}

func TestBloomHeaderOverflowIsRejected(t *testing.T) {
	// nbits = 2^64-1 makes (nbits+7)/8 wrap around to 0.
	p := []byte{1, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}
	if _, err := decodeBloom(p); err == nil {
		t.Error("overflowing nbits was accepted")
	}
}

type memFile struct {
	*bytes.Reader
	size int64
}

func (m memFile) Size() int64  { return m.size }
func (m memFile) Close() error { return nil }

var _ io.ReaderAt = memFile{}

func TestTruncatedFileIsRejected(t *testing.T) {
	fs, name := build(t, genEntries(100, 30), WriterOptions{BlockSize: 1024})
	orig, _ := os.ReadFile(filepath.Join(fs.Root(), name))
	for _, n := range []int{0, 10, footerSize - 1, len(orig) / 2, len(orig) - 1} {
		if err := scanAll(orig[:n]); err == nil {
			t.Errorf("file truncated to %d bytes was accepted", n)
		}
	}
}

func FuzzOpen(f *testing.F) {
	fs, _ := gfs.NewLocal(f.TempDir())
	w, _ := NewWriter(fs, "seed.sst", WriterOptions{BlockSize: 256})
	for _, e := range genEntries(20, 10) {
		w.Add(e.key, e.val)
	}
	w.Finish()
	seed, _ := os.ReadFile(filepath.Join(fs.Root(), "seed.sst"))
	f.Add(seed)
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, image []byte) {
		// Arbitrary bytes must produce an error or a clean scan, never a panic.
		_ = scanAll(image)
	})
}

func BenchmarkPointLookup(b *testing.B) {
	entries := genEntries(50000, 1000/3)
	fs, name := build(b, entries, WriterOptions{})
	r := open(b, fs, name)
	it := r.NewIterator()
	rnd := rand.New(rand.NewSource(1))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		row := fmt.Sprintf("row%06d", rnd.Intn(50000))
		it.Seek(cell.RowPrefix(row))
		if !it.Valid() {
			b.Fatal("lookup failed")
		}
	}
}
