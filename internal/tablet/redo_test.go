package tablet

import (
	"fmt"
	"strings"
	"testing"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	"github.com/tusharshrivastava62/bigtable-go/internal/commitlog"
	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
	"github.com/tusharshrivastava62/bigtable-go/internal/sstable"
)

// moveEnv lets a tablet run on one "server" (a commit log) and then another,
// over the same shared file system and manifest, the way a tablet moves
// between tablet servers.
type moveEnv struct {
	t     *testing.T
	fs    *gfs.Local
	store ManifestStore
	clock *fakeClock
	log   *commitlog.Log
	tab   *Tablet
}

func newMoveEnv(t *testing.T) *moveEnv {
	fs, err := gfs.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	e := &moveEnv{t: t, fs: fs, store: NewFileStore(fs, "tablets/t1/MANIFEST"), clock: &fakeClock{}}
	e.clock.ns.Store(int64(1_000_000) * int64(1e9))
	t.Cleanup(e.stop)
	return e
}

// on opens the tablet on the server whose commit log lives in logDir.
func (e *moveEnv) on(logDir string, start, end string) {
	e.t.Helper()
	log, err := commitlog.Open(e.fs, logDir, commitlog.Options{})
	if err != nil {
		e.t.Fatal(err)
	}
	tab, err := Open(Options{
		Table: "webtable", StartRow: start, EndRow: end, FS: e.fs, Dir: "tablets/t1", Store: e.store,
		Log: log, Families: testFamilies(), Now: e.clock.Now, SSTable: sstable.WriterOptions{BlockSize: 512},
	})
	if err != nil {
		log.Close()
		e.t.Fatal(err)
	}
	e.log, e.tab = log, tab
}

// stop drops the tablet without flushing, as a crash does.
func (e *moveEnv) stop() {
	if e.tab != nil {
		e.tab.Close()
		e.tab = nil
	}
	if e.log != nil {
		e.log.Close()
		e.log = nil
	}
}

func (e *moveEnv) write(rows int, prefix string) {
	for i := 0; i < rows; i++ {
		row := fmt.Sprintf("%s%03d", prefix, i)
		if _, err := e.tab.Mutate(row, []Mutation{SetAt("f", "q", 1, []byte(row))}); err != nil {
			e.t.Fatal(err)
		}
	}
}

func (e *moveEnv) has(rows int, prefix string) int {
	missing := 0
	for i := 0; i < rows; i++ {
		row := fmt.Sprintf("%s%03d", prefix, i)
		cs, err := e.tab.Read(row, ReadOptions{})
		if err != nil || len(cs) != 1 || string(cs[0].Value) != row {
			missing++
		}
	}
	return missing
}

func TestOpenRecordsItsCommitLogBeforeServing(t *testing.T) {
	e := newMoveEnv(t)
	e.on("logs/A", "", "")
	m, ok, _ := e.store.Load()
	if !ok {
		t.Fatal("no manifest was saved")
	}
	if seq, listed := m.Redo["logs/A"]; !listed || seq != 0 {
		t.Errorf("redo points = %v; the server's log must be listed before the first write", m.Redo)
	}
}

// A redo sequence number belongs to one server's log. After a tablet moves, the
// new server's own log starts again from 1; a number carried over from the old
// server must not make it skip records.
func TestRedoPointsDoNotCrossServers(t *testing.T) {
	e := newMoveEnv(t)
	e.on("logs/A", "", "")
	e.write(60, "a") // sequence numbers 1 to 60 in A's log
	if err := e.tab.MinorCompaction(); err != nil {
		t.Fatal(err)
	}
	if got := e.tab.Manifest().Redo["logs/A"]; got != 60 {
		t.Fatalf("A's redo point = %d, want 60", got)
	}
	e.stop()

	e.on("logs/B", "", "") // the tablet moves to B
	e.write(5, "b")        // B's sequence numbers 1 to 5, all below A's 60
	e.stop()               // B crashes before flushing

	e.on("logs/B", "", "") // and comes back
	if n := e.tab.Stats.ReplayedRecords.Load(); n != 5 {
		t.Errorf("replayed %d records, want the 5 written on B", n)
	}
	if missing := e.has(5, "b"); missing != 0 {
		t.Errorf("%d of B's acknowledged writes were lost because A's redo number hid them", missing)
	}
	if missing := e.has(60, "a"); missing != 0 {
		t.Errorf("%d rows written on A are missing", missing)
	}
}

// When a server dies, the next owner finds the unflushed data in the dead
// server's log, which the manifest lists.
func TestRecoversFromTheDeadServersLog(t *testing.T) {
	e := newMoveEnv(t)
	e.on("logs/A", "", "")
	e.write(20, "x")
	e.tab.MinorCompaction() // 20 rows flushed
	e.write(30, "y")        // 30 only in A's log
	e.stop()                // A dies

	e.on("logs/B", "", "")
	if n := e.tab.Stats.ReplayedRecords.Load(); n != 30 {
		t.Errorf("replayed %d records from A's log, want 30", n)
	}
	if e.has(20, "x") != 0 || e.has(30, "y") != 0 {
		t.Fatal("data missing after taking over from a dead server")
	}
	// Until B flushes, A's log is still needed. Crash B and recover again.
	e.stop()
	e.on("logs/C", "", "")
	if e.has(30, "y") != 0 {
		t.Fatal("the recovered data was lost when the recovering server also died")
	}

	// After a flush the old log is consumed: a later owner does not replay it.
	e.tab.MinorCompaction()
	m := e.tab.Manifest()
	if m.Redo["logs/A"] != 50 && m.Redo["logs/A"] < 50 {
		t.Errorf("A's redo point = %d after its data was flushed", m.Redo["logs/A"])
	}
	e.stop()
	e.on("logs/D", "", "")
	if n := e.tab.Stats.ReplayedRecords.Load(); n != 0 {
		t.Errorf("replayed %d records; everything was flushed", n)
	}
	if e.has(30, "y") != 0 {
		t.Error("data missing after the final move")
	}
}

// Replaying a log from before a major compaction must not bring back data that
// compaction dropped along with its deletion.
func TestOldLogDoesNotResurrectDeletedData(t *testing.T) {
	e := newMoveEnv(t)
	e.on("logs/A", "", "")
	e.tab.Mutate("r", []Mutation{SetAt("f", "q", 5, []byte("v"))})
	e.tab.Mutate("r", []Mutation{DeleteColumnAt("f", "q", 10)})
	e.tab.MinorCompaction()
	e.tab.MajorCompaction() // drops the value and its deletion entry
	e.stop()

	e.on("logs/B", "", "")
	if n := e.tab.Stats.ReplayedRecords.Load(); n != 0 {
		t.Errorf("replayed %d records of a log that was fully flushed", n)
	}
	if cs, _ := e.tab.Read("r", all); len(cs) != 0 {
		t.Errorf("deleted data came back: %s", dump(cs))
	}
}

// ---- tablets that share SSTables ---------------------------------------------------

func TestChildTabletsOnlyKeepTheirOwnRows(t *testing.T) {
	fs, _ := gfs.NewLocal(t.TempDir())
	clock := &fakeClock{}
	clock.ns.Store(int64(1_000_000) * int64(1e9))
	log, _ := commitlog.Open(fs, "logs/A", commitlog.Options{})
	defer log.Close()

	// A parent tablet over the whole table writes the SSTable the children will
	// share.
	parent, err := Open(Options{Table: "webtable", FS: fs, Dir: "tablets/webtable/max", Log: log,
		Families: testFamilies(), Now: clock.Now, SSTable: sstable.WriterOptions{BlockSize: 256}})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 200; i++ {
		row := fmt.Sprintf("r%03d", i)
		parent.Mutate(row, []Mutation{SetAt("f", "q", 1, []byte(row))})
	}
	parent.MinorCompaction()
	shared := parent.Manifest()
	parent.Close()

	open := func(start, end, dir string) *Tablet {
		store := NewFileStore(fs, dir+"/MANIFEST")
		m := Manifest{Table: "webtable", StartRow: []byte(start), EndRow: []byte(end), SSTables: shared.SSTables,
			Redo: copyRedo(shared.Redo), NextFile: 1}
		if err := store.Save(m); err != nil {
			t.Fatal(err)
		}
		tb, err := Open(Options{Table: "webtable", StartRow: start, EndRow: end, FS: fs, Dir: dir, Store: store, Log: log,
			Families: testFamilies(), Now: clock.Now, SSTable: sstable.WriterOptions{BlockSize: 256}})
		if err != nil {
			t.Fatal(err)
		}
		return tb
	}
	left := open("", "r100", "tablets/webtable/left")
	right := open("r100", "", "tablets/webtable/right")
	defer left.Close()
	defer right.Close()

	if !left.HasInheritedSSTables() || left.OwnedBytes() != 0 {
		t.Errorf("a fresh child owns nothing: owned=%d inherited=%v", left.OwnedBytes(), left.HasInheritedSSTables())
	}
	if _, err := left.Read("r150", all); err == nil {
		t.Error("the left child served a row of the right child")
	}
	if cs, _ := left.Read("r050", all); len(cs) != 1 {
		t.Errorf("left child cannot read its own row: %s", dump(cs))
	}

	for _, tb := range []*Tablet{left, right} {
		if err := tb.MajorCompaction(); err != nil {
			t.Fatal(err)
		}
	}
	check := func(tb *Tablet, lo, hi string) {
		if tb.HasInheritedSSTables() {
			t.Error("still reading the parent's SSTables after a major compaction")
		}
		names := tb.SSTables()
		if len(names) != 1 {
			t.Fatalf("SSTables = %v", names)
		}
		f, _ := fs.Open(names[0])
		r, _ := sstable.Open(f)
		defer r.Close()
		n := 0
		it := r.NewIterator()
		for it.Seek(nil); it.Valid(); it.Next() {
			k, _ := cell.DecodeKey(it.Key())
			if k.Row < lo || (hi != "" && k.Row >= hi) {
				t.Fatalf("SSTable of [%q,%q) holds row %q", lo, hi, k.Row)
			}
			n++
		}
		if n == 0 {
			t.Error("a child's SSTable is empty")
		}
	}
	check(left, "", "r100")
	check(right, "r100", "")
	if left.OwnedBytes() == 0 || right.OwnedBytes() == 0 {
		t.Error("children should own their compacted SSTables")
	}
}

func TestSplitPoint(t *testing.T) {
	e := newEnv(t, func(o *Options) { o.SSTable = sstable.WriterOptions{BlockSize: 256} })
	if _, ok := e.tab.SplitPoint(); ok {
		t.Error("an empty tablet cannot be split")
	}
	for i := 0; i < 400; i++ {
		row := fmt.Sprintf("r%04d", i)
		e.mutate(row, SetAt("f", "q", 1, make([]byte, 40)))
	}
	e.tab.MinorCompaction()
	row, ok := e.tab.SplitPoint()
	if !ok {
		t.Fatal("no split point")
	}
	if row <= "r0000" || row >= "r0399" || !strings.HasPrefix(row, "r0") {
		t.Errorf("split point %q is not inside the data", row)
	}
	// It should be near the middle.
	var n int
	fmt.Sscanf(row, "r%d", &n)
	if n < 120 || n > 280 {
		t.Errorf("split point %q is far from the median", row)
	}

	// A bounded tablet only offers points inside its range.
	e2 := newEnv(t, func(o *Options) {
		o.StartRow, o.EndRow = "r0100", "r0200"
		o.SSTable = sstable.WriterOptions{BlockSize: 256}
	})
	for i := 100; i < 200; i++ {
		e2.mutate(fmt.Sprintf("r%04d", i), SetAt("f", "q", 1, make([]byte, 40)))
	}
	e2.tab.MinorCompaction()
	if row, ok := e2.tab.SplitPoint(); !ok || row <= "r0100" || row >= "r0200" {
		t.Errorf("split point %q (%v) outside (r0100, r0200)", row, ok)
	}
}

// A table that was deleted and created again with the same name must not get the
// old table's data back from the commit log.
func TestNewTabletDoesNotReplayAnEarlierTabletsRecords(t *testing.T) {
	fs, _ := gfs.NewLocal(t.TempDir())
	clock := &fakeClock{}
	clock.ns.Store(int64(1_000_000) * int64(1e9))
	log, _ := commitlog.Open(fs, "logs/A", commitlog.Options{})
	defer log.Close()
	open := func(dir string) *Tablet {
		tb, err := Open(Options{Table: "webtable", FS: fs, Dir: dir, Store: NewFileStore(fs, dir+"/MANIFEST"),
			Log: log, Families: testFamilies(), Now: clock.Now})
		if err != nil {
			t.Fatal(err)
		}
		return tb
	}
	old := open("tablets/old")
	for i := 0; i < 20; i++ {
		old.Mutate(fmt.Sprintf("r%02d", i), []Mutation{SetAt("f", "q", 1, []byte("old"))})
	}
	old.Close() // never flushed: the data is only in the log

	fresh := open("tablets/fresh") // the same table name, a new tablet, a new manifest
	defer fresh.Close()
	if n := fresh.Stats.ReplayedRecords.Load(); n != 0 {
		t.Errorf("replayed %d records written before this tablet existed", n)
	}
	if cs, _ := fresh.Read("r05", all); len(cs) != 0 {
		t.Errorf("the deleted table's data came back: %s", dump(cs))
	}
	// Its own writes are still recovered after a restart.
	fresh.Mutate("new", []Mutation{SetAt("f", "q", 1, []byte("mine"))})
	fresh.Close()
	again := open("tablets/fresh")
	defer again.Close()
	if cs, _ := again.Read("new", all); len(cs) != 1 {
		t.Errorf("the new tablet's own write was lost: %s", dump(cs))
	}
	if cs, _ := again.Read("r05", all); len(cs) != 0 {
		t.Errorf("old data appeared after a restart: %s", dump(cs))
	}
}
