package tablet

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	"github.com/tusharshrivastava62/bigtable-go/internal/commitlog"
	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
	"github.com/tusharshrivastava62/bigtable-go/internal/sstable"
)

type fakeClock struct{ ns atomic.Int64 }

func (c *fakeClock) Now() time.Time          { return time.Unix(0, c.ns.Load()) }
func (c *fakeClock) Advance(d time.Duration) { c.ns.Add(int64(d)) }

type env struct {
	t     *testing.T
	fs    *gfs.Local
	clock *fakeClock
	log   *commitlog.Log
	tab   *Tablet
	opts  Options
}

func testFamilies() map[string]FamilyPolicy {
	return map[string]FamilyPolicy{
		"f": {}, "g": {}, "anchor": {},
		"contents": {MaxVersions: 3},
		"recent":   {MaxAge: time.Hour},
	}
}

func newEnv(t *testing.T, mod func(*Options)) *env {
	t.Helper()
	fs, err := gfs.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, fs: fs, clock: &fakeClock{}}
	e.clock.ns.Store(int64(1_000_000) * int64(time.Second))
	e.opts = Options{
		Table: "webtable", FS: fs, Dir: "tablets/t1", Families: testFamilies(),
		Now: e.clock.Now, SSTable: sstable.WriterOptions{BlockSize: 1024},
	}
	if mod != nil {
		mod(&e.opts)
	}
	e.open()
	t.Cleanup(e.shutdown)
	return e
}

func (e *env) open() {
	e.t.Helper()
	log, err := commitlog.Open(e.fs, "log", commitlog.Options{})
	if err != nil {
		e.t.Fatal(err)
	}
	e.log = log
	o := e.opts
	o.Log = log
	tab, err := Open(o)
	if err != nil {
		e.t.Fatal(err)
	}
	e.tab = tab
}

func (e *env) shutdown() {
	if e.tab != nil {
		e.tab.Close()
		e.tab = nil
	}
	if e.log != nil {
		e.log.Close()
		e.log = nil
	}
}

// reopen simulates a crash and restart: the memtable is lost, and the tablet
// rebuilds it from the commit log.
func (e *env) reopen() {
	e.t.Helper()
	e.shutdown()
	e.open()
}

func dump(cells []cell.Cell) string {
	parts := make([]string, len(cells))
	for i, c := range cells {
		parts[i] = fmt.Sprintf("%s:%s@%d=%s", c.Key.Family, c.Key.Qualifier, c.Key.Timestamp, c.Value)
	}
	return strings.Join(parts, " ")
}

func (e *env) read(row string, opts ReadOptions) string {
	e.t.Helper()
	cs, err := e.tab.Read(row, opts)
	if err != nil {
		e.t.Fatalf("Read(%q): %v", row, err)
	}
	return dump(cs)
}

func (e *env) mutate(row string, muts ...Mutation) int64 {
	e.t.Helper()
	ts, err := e.tab.Mutate(row, muts)
	if err != nil {
		e.t.Fatalf("Mutate(%q): %v", row, err)
	}
	return ts
}

var all = ReadOptions{MaxVersions: AllVersions}

func b(s string) []byte { return []byte(s) }

// ---------------------------------------------------------------------------

func TestWriteReadVersions(t *testing.T) {
	e := newEnv(t, nil)
	e.mutate("com.cnn.www", SetAt("anchor", "cnnsi.com", 9, b("CNN")), SetAt("anchor", "my.look.ca", 8, b("CNN.com")))
	e.mutate("com.cnn.www", SetAt("f", "contents", 3, b("v3")))
	e.mutate("com.cnn.www", SetAt("f", "contents", 6, b("v6")))
	e.mutate("com.cnn.www", SetAt("f", "contents", 5, b("v5")))

	if got, want := e.read("com.cnn.www", all),
		"anchor:cnnsi.com@9=CNN anchor:my.look.ca@8=CNN.com f:contents@6=v6 f:contents@5=v5 f:contents@3=v3"; got != want {
		t.Errorf("all versions:\n got %s\nwant %s", got, want)
	}
	// By default only the latest version of each column comes back.
	if got, want := e.read("com.cnn.www", ReadOptions{}), "anchor:cnnsi.com@9=CNN anchor:my.look.ca@8=CNN.com f:contents@6=v6"; got != want {
		t.Errorf("latest: got %s want %s", got, want)
	}
	if got := e.read("com.cnn.www", ReadOptions{MaxVersions: 2, Columns: []ColumnFilter{{Family: "f", Qualifier: "contents"}}}); got != "f:contents@6=v6 f:contents@5=v5" {
		t.Errorf("two versions: %s", got)
	}
	if got := e.read("com.cnn.www", ReadOptions{MaxVersions: AllVersions, Start: 4, End: 6, Columns: []ColumnFilter{{Family: "f", AnyQualifier: true}}}); got != "f:contents@5=v5" {
		t.Errorf("time range [4,6): %s", got)
	}
	if got := e.read("com.cnn.www", ReadOptions{Columns: []ColumnFilter{{Family: "anchor", AnyQualifier: true}}}); got != "anchor:cnnsi.com@9=CNN anchor:my.look.ca@8=CNN.com" {
		t.Errorf("family filter: %s", got)
	}
	if got := e.read("nope", all); got != "" {
		t.Errorf("missing row should be empty, got %q", got)
	}
}

func TestEmptyQualifierColumn(t *testing.T) {
	e := newEnv(t, nil)
	e.mutate("r", SetAt("contents", "", 4, b("html")))
	if got := e.read("r", ReadOptions{Columns: []ColumnFilter{{Family: "contents", Qualifier: ""}}}); got != "contents:@4=html" {
		t.Errorf("exact empty qualifier: %q", got)
	}
}

func TestAssignedTimestampsIncrease(t *testing.T) {
	e := newEnv(t, nil) // the fake clock never moves
	t1 := e.mutate("r", Set("f", "q", b("a")))
	t2 := e.mutate("r", Set("f", "q", b("b")))
	if t2 <= t1 {
		t.Fatalf("timestamps %d then %d must increase even with a stalled clock", t1, t2)
	}
	if got := e.read("r", ReadOptions{}); !strings.HasSuffix(got, "=b") {
		t.Errorf("newest write must win: %s", got)
	}
}

func TestValidation(t *testing.T) {
	e := newEnv(t, nil)
	if _, err := e.tab.Mutate("r", nil); !errors.Is(err, ErrEmptyMutation) {
		t.Errorf("empty: %v", err)
	}
	if _, err := e.tab.Mutate("r", []Mutation{Set("nosuch", "q", b("x"))}); !errors.Is(err, ErrUnknownFamily) {
		t.Errorf("unknown family: %v", err)
	}
	if _, err := e.tab.Mutate("r", []Mutation{{Op: 99}}); err == nil {
		t.Error("unknown op accepted")
	}
	if got := e.read("r", all); got != "" {
		t.Errorf("rejected mutations left data behind: %s", got)
	}
}

func TestRowRange(t *testing.T) {
	e := newEnv(t, func(o *Options) { o.StartRow, o.EndRow = "b", "d" })
	for _, row := range []string{"a", "d", "z"} {
		if _, err := e.tab.Mutate(row, []Mutation{Set("f", "q", b("x"))}); !errors.Is(err, ErrWrongTablet) {
			t.Errorf("Mutate(%q): %v", row, err)
		}
		if _, err := e.tab.Read(row, all); !errors.Is(err, ErrWrongTablet) {
			t.Errorf("Read(%q): %v", row, err)
		}
	}
	e.mutate("b", Set("f", "q", b("x")))
	e.mutate("c", Set("f", "q", b("x")))
	// A scan is clamped to what the tablet serves.
	var rows []string
	e.tab.Scan("", "", ReadOptions{}, 0, func(c cell.Cell) bool { rows = append(rows, c.Key.Row); return true })
	if fmt.Sprint(rows) != "[b c]" {
		t.Errorf("scan = %v", rows)
	}
}

func TestScan(t *testing.T) {
	e := newEnv(t, nil)
	for i := 0; i < 20; i++ {
		row := fmt.Sprintf("row%02d", i)
		e.mutate(row, Set("f", "a", b(row)), Set("f", "b", b(row)))
	}
	e.mutate("row05", DeleteRow())
	e.tab.MinorCompaction()
	e.mutate("row10", DeleteColumn("f", "a"))

	collect := func(start, end string, limit int64) []string {
		var out []string
		err := e.tab.Scan(start, end, ReadOptions{}, limit, func(c cell.Cell) bool {
			out = append(out, c.Key.Row+"/"+c.Key.Qualifier)
			return true
		})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	got := collect("row03", "row07", 0)
	want := "[row03/a row03/b row04/a row04/b row06/a row06/b]" // row05 is deleted
	if fmt.Sprint(got) != want {
		t.Errorf("scan [row03,row07) = %v, want %s", got, want)
	}
	if got := collect("row09", "row12", 0); fmt.Sprint(got) != "[row09/a row09/b row10/b row11/a row11/b]" {
		t.Errorf("column delete inside a scan: %v", got)
	}
	if got := collect("", "", 3); len(got) != 6 || got[5] != "row02/b" {
		t.Errorf("row limit 3 should return 3 rows (6 cells), got %v", got)
	}
	// Stopping early from the callback.
	n := 0
	e.tab.Scan("", "", ReadOptions{}, 0, func(cell.Cell) bool { n++; return n < 4 })
	if n != 4 {
		t.Errorf("callback stop: saw %d cells", n)
	}
}

// ---- deletes ---------------------------------------------------------------

func TestDeleteColumn(t *testing.T) {
	e := newEnv(t, nil)
	e.mutate("r", SetAt("f", "a", 5, b("a5")), SetAt("f", "a", 6, b("a6")), SetAt("f", "b", 5, b("b5")))
	e.mutate("r", DeleteColumnAt("f", "a", 6))
	if got := e.read("r", all); got != "f:b@5=b5" {
		t.Errorf("after delete: %s", got)
	}
	// A newer write after the delete is visible.
	e.mutate("r", SetAt("f", "a", 7, b("a7")))
	if got := e.read("r", all); got != "f:a@7=a7 f:b@5=b5" {
		t.Errorf("write after delete: %s", got)
	}
}

func TestDeleteFamilyAndRow(t *testing.T) {
	e := newEnv(t, nil)
	e.mutate("r", SetAt("f", "a", 5, b("1")), SetAt("f", "", 5, b("2")), SetAt("g", "a", 5, b("3")))
	e.mutate("r", DeleteFamilyAt("f", 5))
	if got := e.read("r", all); got != "g:a@5=3" {
		t.Errorf("after family delete: %s", got)
	}
	e.mutate("r", SetAt("f", "", 9, b("new"))) // newer than the delete, empty qualifier
	if got := e.read("r", all); got != "f:@9=new g:a@5=3" {
		t.Errorf("after rewriting the family: %s", got)
	}
	e.mutate("r", DeleteRowAt(7))
	if got := e.read("r", all); got != "f:@9=new" {
		t.Errorf("row delete at 7 hides g@5 but not f@9: %s", got)
	}
	e.mutate("r", DeleteRowAt(100))
	if got := e.read("r", all); got != "" {
		t.Errorf("row should be empty: %s", got)
	}
}

// Within one mutation, tablet-assigned timestamps follow operation order.
func TestDeleteThenSetInOneMutation(t *testing.T) {
	e := newEnv(t, nil)
	e.mutate("r", Set("f", "q", b("old")))
	e.mutate("r", DeleteColumn("f", "q"), Set("f", "q", b("new")))
	if got := e.read("r", all); !strings.HasSuffix(got, "=new") || strings.Count(got, "@") != 1 {
		t.Errorf("delete then set must leave the new value: %s", got)
	}
	e.mutate("r", Set("f", "q", b("last")), DeleteColumn("f", "q"))
	if got := e.read("r", all); got != "" {
		t.Errorf("set then delete must leave nothing: %s", got)
	}
}

// Deletions in one layer must hide data in older layers, and survive flushes.
func TestDeletesAcrossLayers(t *testing.T) {
	e := newEnv(t, nil)
	e.mutate("r", SetAt("f", "a", 5, b("a")), SetAt("g", "b", 5, b("b")), SetAt("f", "c", 5, b("c")))
	e.tab.MinorCompaction() // SSTable 1
	e.mutate("r", DeleteColumnAt("f", "a", 5))
	e.tab.MinorCompaction() // SSTable 2 holds the tombstone
	e.mutate("r", DeleteFamilyAt("g", 5))
	if got := e.read("r", all); got != "f:c@5=c" {
		t.Errorf("tombstones in memtable and SSTable: %s", got)
	}
	e.reopen()
	if got := e.read("r", all); got != "f:c@5=c" {
		t.Errorf("after reopen: %s", got)
	}
}

// ---- counters and read-modify-write ----------------------------------------

func TestIncrement(t *testing.T) {
	e := newEnv(t, nil)
	e.mutate("r", Increment("f", "hits", 1))
	e.mutate("r", Increment("f", "hits", 2), Increment("f", "hits", 4)) // accumulate within a mutation
	cs, _ := e.tab.Read("r", ReadOptions{})
	if v, err := DecodeCounter(cs[0].Value); err != nil || v != 7 {
		t.Errorf("counter = %d, %v; want 7", v, err)
	}
	e.mutate("r", Set("f", "name", b("not a counter")))
	if _, err := e.tab.Mutate("r", []Mutation{Increment("f", "name", 1)}); !errors.Is(err, ErrNotCounter) {
		t.Errorf("increment of a string: %v", err)
	}
}

func TestConcurrentIncrementsAreAtomic(t *testing.T) {
	e := newEnv(t, nil)
	const workers, each = 8, 100
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				if _, err := e.tab.Mutate("counter", []Mutation{Increment("f", "n", 1)}); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	check := func(when string) {
		cs, _ := e.tab.Read("counter", ReadOptions{})
		if v, _ := DecodeCounter(cs[0].Value); v != workers*each {
			t.Errorf("%s: counter = %d, want %d", when, v, workers*each)
		}
	}
	check("live")
	e.reopen()
	check("after crash and replay")
}

func TestReadModifyWriteIsAtomic(t *testing.T) {
	e := newEnv(t, nil)
	e.mutate("acct", Set("f", "balance", b("0")))
	const workers, each = 6, 60
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				_, err := e.tab.ReadModifyWrite("acct", ReadOptions{Columns: []ColumnFilter{{Family: "f", Qualifier: "balance"}}},
					func(cur []cell.Cell) ([]Mutation, error) {
						var n int
						fmt.Sscanf(string(cur[0].Value), "%d", &n)
						return []Mutation{Set("f", "balance", b(fmt.Sprint(n+1)))}, nil
					})
				if err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if got := e.read("acct", ReadOptions{}); !strings.HasSuffix(got, fmt.Sprintf("=%d", workers*each)) {
		t.Errorf("lost updates: %s", got)
	}
	// A callback that returns nothing writes nothing.
	before := e.tab.Stats.Mutations.Load()
	e.tab.ReadModifyWrite("acct", ReadOptions{}, func([]cell.Cell) ([]Mutation, error) { return nil, nil })
	if e.tab.Stats.Mutations.Load() != before {
		t.Error("an empty read-modify-write must not write")
	}
	// An error from the callback aborts.
	sentinel := errors.New("stop")
	if _, err := e.tab.ReadModifyWrite("acct", ReadOptions{}, func([]cell.Cell) ([]Mutation, error) { return nil, sentinel }); err != sentinel {
		t.Errorf("err = %v", err)
	}
}

// ---- readers see a row atomically -------------------------------------------

func TestRowAtomicityAcrossFlushes(t *testing.T) {
	e := newEnv(t, nil)
	e.mutate("hot", Set("f", "a", b("-1")), Set("f", "b", b("-1")), Set("f", "c", b("-1")), Set("g", "d", b("-1")))
	var stop atomic.Bool
	var torn atomic.Int64
	var wg sync.WaitGroup
	for r := 0; r < 3; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				cs, err := e.tab.Read("hot", ReadOptions{})
				if err != nil {
					t.Error(err)
					return
				}
				if len(cs) != 4 {
					torn.Add(1)
					continue
				}
				for _, c := range cs[1:] {
					if string(c.Value) != string(cs[0].Value) {
						torn.Add(1)
					}
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			e.tab.MinorCompaction()
			time.Sleep(time.Millisecond)
		}
	}()
	for gen := 0; gen < 1500; gen++ {
		v := b(fmt.Sprint(gen))
		e.mutate("hot", Set("f", "a", v), Set("f", "b", v), Set("f", "c", v), Set("g", "d", v))
	}
	stop.Store(true)
	wg.Wait()
	if torn.Load() != 0 {
		t.Errorf("readers saw %d torn rows", torn.Load())
	}
}

// ---- compactions -----------------------------------------------------------

func TestMinorCompactionMovesDataToSSTable(t *testing.T) {
	e := newEnv(t, nil)
	for i := 0; i < 50; i++ {
		row := fmt.Sprintf("r%03d", i)
		e.mutate(row, Set("f", "q", b(row)))
	}
	if len(e.tab.SSTables()) != 0 || e.tab.MemtableSize() == 0 {
		t.Fatal("expected data only in the memtable")
	}
	if err := e.tab.MinorCompaction(); err != nil {
		t.Fatal(err)
	}
	if len(e.tab.SSTables()) != 1 || e.tab.MemtableSize() != 0 {
		t.Errorf("after minor compaction: %d SSTables, memtable %d bytes", len(e.tab.SSTables()), e.tab.MemtableSize())
	}
	if got := e.read("r007", ReadOptions{}); got != fmt.Sprintf("f:q@%d=r007", 1_000_000*int64(time.Second/time.Microsecond)+8) {
		t.Logf("read after compaction: %s", got) // timestamp depends on assignment order
	}
	if got := e.read("r007", ReadOptions{}); !strings.HasSuffix(got, "=r007") {
		t.Errorf("read after compaction: %s", got)
	}
	// An empty memtable is a no-op.
	if err := e.tab.MinorCompaction(); err != nil || len(e.tab.SSTables()) != 1 {
		t.Errorf("empty minor compaction: %v, %d SSTables", err, len(e.tab.SSTables()))
	}
}

func fillAndFlush(e *env, rounds int) {
	for r := 0; r < rounds; r++ {
		for i := 0; i < 20; i++ {
			row := fmt.Sprintf("r%02d", i)
			e.mutate(row, SetAt("f", "q", int64(r+1), b(fmt.Sprintf("round%d", r))))
		}
		if err := e.tab.MinorCompaction(); err != nil {
			e.t.Fatal(err)
		}
	}
}

func TestMergingCompaction(t *testing.T) {
	e := newEnv(t, nil)
	fillAndFlush(e, 5)
	before := e.read("r03", all)
	if len(e.tab.SSTables()) != 5 {
		t.Fatalf("SSTables = %d", len(e.tab.SSTables()))
	}
	e.mutate("r03", SetAt("f", "q", 99, b("in-memtable")))
	if err := e.tab.MergingCompaction(0, 3); err != nil { // memtable + newest 3
		t.Fatal(err)
	}
	if got := len(e.tab.SSTables()); got != 3 {
		t.Errorf("SSTables = %d, want 3 (merged 3 plus the memtable into one, 2 untouched)", got)
	}
	if got := e.read("r03", all); got != "f:q@99=in-memtable "+before {
		t.Errorf("merged view differs:\n got %s\nwant %s", got, "f:q@99=in-memtable "+before)
	}
	// A run that excludes the newest SSTable merges without the memtable, whose
	// data is newer than the SSTables in between.
	e.mutate("r04", SetAt("f", "q", 100, b("still-in-memtable")))
	if err := e.tab.MergingCompaction(1, 3); err != nil {
		t.Fatal(err)
	}
	if e.tab.MemtableSize() == 0 {
		t.Error("a run that excludes the newest SSTable absorbed the memtable")
	}
	if got := e.read("r04", all); !strings.Contains(got, "still-in-memtable") {
		t.Errorf("r04 = %s", got)
	}
}

func TestMajorCompactionRemovesDeletions(t *testing.T) {
	e := newEnv(t, nil)
	e.mutate("r1", SetAt("f", "a", 5, b("x")), SetAt("f", "b", 5, b("y")), SetAt("g", "c", 5, b("z")))
	e.mutate("r2", SetAt("f", "a", 5, b("keep")))
	e.tab.MinorCompaction()
	e.mutate("r1", DeleteColumnAt("f", "a", 5), DeleteFamilyAt("g", 5))
	e.mutate("r3", SetAt("f", "a", 5, b("gone")))
	e.tab.MinorCompaction()
	e.mutate("r3", DeleteRowAt(5))
	if err := e.tab.MajorCompaction(); err != nil {
		t.Fatal(err)
	}
	if got := len(e.tab.SSTables()); got != 1 {
		t.Fatalf("SSTables = %d, want 1", got)
	}
	if e.read("r1", all) != "f:b@5=y" || e.read("r2", all) != "f:a@5=keep" || e.read("r3", all) != "" {
		t.Errorf("data after major compaction: r1=%q r2=%q r3=%q", e.read("r1", all), e.read("r2", all), e.read("r3", all))
	}
	// The SSTable holds only live puts: no deletion entries and no shadowed data.
	for _, k := range sstableKeys(t, e, e.tab.SSTables()[0]) {
		if k.Kind != cell.KindPut {
			t.Errorf("deletion entry survived major compaction: %+v", k)
		}
	}
	if n := len(sstableKeys(t, e, e.tab.SSTables()[0])); n != 2 {
		t.Errorf("SSTable has %d entries, want the 2 live cells", n)
	}
}

func TestMajorCompactionCanEmptyATablet(t *testing.T) {
	e := newEnv(t, nil)
	e.mutate("r", SetAt("f", "a", 5, b("x")))
	e.tab.MinorCompaction()
	e.mutate("r", DeleteRowAt(5))
	if err := e.tab.MajorCompaction(); err != nil {
		t.Fatal(err)
	}
	if len(e.tab.SSTables()) != 0 || e.read("r", all) != "" {
		t.Errorf("SSTables = %v", e.tab.SSTables())
	}
	e.reopen()
	if len(e.tab.SSTables()) != 0 || e.read("r", all) != "" {
		t.Error("an emptied tablet must stay empty after reopen")
	}
}

// Dropping deletion entries has a visible consequence for clients that supply
// their own timestamps; this test records it so the behavior is deliberate.
func TestMajorCompactionDropsDeletionTimestampMasking(t *testing.T) {
	e := newEnv(t, nil)
	e.mutate("r", SetAt("f", "q", 5, b("v")))
	e.mutate("r", DeleteColumnAt("f", "q", 10))
	e.mutate("r", SetAt("f", "q", 3, b("late-old")))
	if got := e.read("r", all); got != "" {
		t.Fatalf("a write at ts 3 is hidden by a delete at ts 10: %s", got)
	}
	e.tab.MajorCompaction()
	e.mutate("r", SetAt("f", "q", 3, b("late-old")))
	if got := e.read("r", all); got != "f:q@3=late-old" {
		t.Errorf("after the deletion entry is gone, the old-timestamp write shows: %s", got)
	}
}

func sstableKeys(t *testing.T, e *env, name string) []cell.Key {
	t.Helper()
	f, err := e.fs.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	r, err := sstable.Open(f)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var keys []cell.Key
	it := r.NewIterator()
	for it.Seek(nil); it.Valid(); it.Next() {
		k, err := cell.DecodeKey(it.Key())
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, k)
	}
	return keys
}

func TestVersionGarbageCollection(t *testing.T) {
	e := newEnv(t, nil) // family "contents" keeps 3 versions
	for ts := int64(1); ts <= 6; ts++ {
		e.mutate("r", SetAt("contents", "", ts, b(fmt.Sprintf("v%d", ts))))
		e.mutate("r", SetAt("f", "", ts, b(fmt.Sprintf("v%d", ts))))
	}
	// Reads hide versions that collection would drop, even before it runs.
	if got := e.read("r", ReadOptions{MaxVersions: AllVersions, Columns: []ColumnFilter{{Family: "contents", AnyQualifier: true}}}); got != "contents:@6=v6 contents:@5=v5 contents:@4=v4" {
		t.Errorf("contents before compaction: %s", got)
	}
	e.tab.MinorCompaction()
	e.tab.MajorCompaction()
	keys := sstableKeys(t, e, e.tab.SSTables()[0])
	counts := map[string]int{}
	for _, k := range keys {
		counts[k.Family]++
	}
	if counts["contents"] != 3 || counts["f"] != 6 {
		t.Errorf("entries per family after major compaction = %v, want contents:3 f:6", counts)
	}
}

func TestAgeGarbageCollection(t *testing.T) {
	e := newEnv(t, nil) // family "recent" keeps one hour
	now := e.clock.Now().UnixMicro()
	e.mutate("r", SetAt("recent", "q", now-int64(2*time.Hour/time.Microsecond), b("old")))
	e.mutate("r", SetAt("recent", "q", now-int64(10*time.Minute/time.Microsecond), b("fresh")))
	if got := e.read("r", all); !strings.HasSuffix(got, "=fresh") || strings.Contains(got, "old") {
		t.Errorf("expired version must be hidden: %s", got)
	}
	e.tab.MinorCompaction()
	e.clock.Advance(2 * time.Hour)
	if got := e.read("r", all); got != "" {
		t.Errorf("everything has expired: %s", got)
	}
	e.tab.MajorCompaction()
	if len(e.tab.SSTables()) != 0 {
		t.Errorf("an SSTable of expired data should compact away, got %v", e.tab.SSTables())
	}
}

func TestBloomFilterAvoidsDiskReads(t *testing.T) {
	e := newEnv(t, nil)
	for i := 0; i < 200; i++ {
		row := fmt.Sprintf("present%04d", i)
		e.mutate(row, Set("f", "q", b(row)))
	}
	e.tab.MinorCompaction()
	reads, neg := e.tab.BlockReads(), e.tab.BloomNegatives()
	for i := 0; i < 500; i++ {
		if got := e.read(fmt.Sprintf("absent%04d", i), ReadOptions{}); got != "" {
			t.Fatalf("absent row returned %q", got)
		}
	}
	if added := e.tab.BlockReads() - reads; added > 25 { // a few false positives at most
		t.Errorf("%d block reads for 500 absent rows; the Bloom filter should absorb nearly all", added)
	}
	if e.tab.BloomNegatives()-neg < 475 {
		t.Errorf("only %d lookups ruled out", e.tab.BloomNegatives()-neg)
	}
	if got := e.read("present0042", ReadOptions{}); !strings.HasSuffix(got, "=present0042") {
		t.Errorf("present row: %s", got)
	}
}

// A column read must not skip an SSTable that holds a covering deletion.
func TestBloomFilterRespectsCoveringDeletes(t *testing.T) {
	e := newEnv(t, nil)
	e.mutate("r", SetAt("f", "a", 5, b("old")))
	e.tab.MinorCompaction() // SSTable 1: the value
	e.mutate("r", DeleteRowAt(9))
	e.tab.MinorCompaction() // SSTable 2: only a row delete
	col := ReadOptions{MaxVersions: AllVersions, Columns: []ColumnFilter{{Family: "f", Qualifier: "a"}}}
	if got := e.read("r", col); got != "" {
		t.Errorf("column read ignored the row delete: %s", got)
	}
}

// ---- crash recovery ---------------------------------------------------------

func TestRecoveryReplaysUnflushedWrites(t *testing.T) {
	e := newEnv(t, nil)
	for i := 0; i < 10; i++ {
		e.mutate(fmt.Sprintf("r%d", i), SetAt("f", "q", 5, b("flushed")))
	}
	e.tab.MinorCompaction()
	for i := 10; i < 15; i++ {
		e.mutate(fmt.Sprintf("r%d", i), SetAt("f", "q", 5, b("logged")))
	}
	e.mutate("r0", DeleteColumnAt("f", "q", 5))
	e.reopen()
	if got := e.tab.Stats.ReplayedRecords.Load(); got != 6 {
		t.Errorf("replayed %d records; the 10 flushed ones must be skipped, leaving 6", got)
	}
	for i := 1; i < 15; i++ {
		want := "flushed"
		if i >= 10 {
			want = "logged"
		}
		if got := e.read(fmt.Sprintf("r%d", i), all); got != "f:q@5="+want {
			t.Errorf("r%d = %q", i, got)
		}
	}
	if got := e.read("r0", all); got != "" {
		t.Errorf("replayed delete lost: %q", got)
	}
}

func TestRecoveryKeepsTimestampsIncreasing(t *testing.T) {
	e := newEnv(t, nil)
	t1 := e.mutate("r", Set("f", "q", b("a")))
	e.reopen() // the clock has not moved
	t2 := e.mutate("r", Set("f", "q", b("b")))
	if t2 <= t1 {
		t.Errorf("timestamp after recovery %d <= %d before", t2, t1)
	}
	if got := e.read("r", ReadOptions{}); !strings.HasSuffix(got, "=b") {
		t.Errorf("newest write lost its race with replayed data: %s", got)
	}
}

// Every acknowledged write must survive a crash, even when compactions run
// concurrently with writers. This is what the write barrier protects.
func TestNoAcknowledgedWriteLostAcrossCompactions(t *testing.T) {
	e := newEnv(t, nil)
	const writers, each = 8, 150
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; !stop.Load(); i++ {
			switch i % 4 {
			case 3:
				e.tab.MajorCompaction()
			case 2:
				e.tab.MergingCompaction(0, len(e.tab.SSTables())/2+1)
			default:
				e.tab.MinorCompaction()
			}
		}
	}()
	var ww sync.WaitGroup
	for w := 0; w < writers; w++ {
		ww.Add(1)
		go func(w int) {
			defer ww.Done()
			for i := 0; i < each; i++ {
				row := fmt.Sprintf("w%d-%03d", w, i)
				if _, err := e.tab.Mutate(row, []Mutation{SetAt("f", "q", 1, b(row))}); err != nil {
					t.Error(err)
					return
				}
			}
		}(w)
	}
	ww.Wait()
	stop.Store(true)
	wg.Wait()

	check := func(when string) {
		missing := 0
		for w := 0; w < writers; w++ {
			for i := 0; i < each; i++ {
				row := fmt.Sprintf("w%d-%03d", w, i)
				if got := e.read(row, ReadOptions{}); got != "f:q@1="+row {
					missing++
				}
			}
		}
		if missing != 0 {
			t.Errorf("%s: %d of %d acknowledged writes missing", when, missing, writers*each)
		}
	}
	check("live")
	e.reopen()
	check("after crash")
}

// The failure the write barrier exists to prevent, made deterministic: write A
// is logged first and held before its memtable apply, write B is logged second
// and completes, and a compaction then runs. Without the barrier the
// compaction sets its redo point above A's sequence number, A lands in the new
// memtable, and a crash replays from after A, losing an acknowledged write.
func TestWriteBarrierProtectsRedoPoint(t *testing.T) {
	e := newEnv(t, nil)
	hold, release := make(chan struct{}), make(chan struct{})
	e.tab.afterAppend = func(row string) {
		if row == "A" {
			close(hold)
			<-release
		}
	}
	aDone := make(chan error, 1)
	go func() {
		_, err := e.tab.Mutate("A", []Mutation{SetAt("f", "q", 1, b("a"))})
		aDone <- err
	}()
	<-hold
	e.mutate("B", SetAt("f", "q", 1, b("b"))) // B completes while A is mid-write

	compacted := make(chan error, 1)
	go func() { compacted <- e.tab.MinorCompaction() }()
	time.Sleep(150 * time.Millisecond) // the barrier should be holding the compaction back
	close(release)
	if err := <-aDone; err != nil {
		t.Fatal(err)
	}
	if err := <-compacted; err != nil {
		t.Fatal(err)
	}
	e.tab.afterAppend = nil

	e.reopen() // crash
	if got := e.read("A", all); got != "f:q@1=a" {
		t.Errorf("write A lost across the crash: %q", got)
	}
	if got := e.read("B", all); got != "f:q@1=b" {
		t.Errorf("write B lost across the crash: %q", got)
	}
}

// If saving the manifest fails, the tablet must keep serving the old state, and
// a retry must succeed.
type flakyStore struct {
	ManifestStore
	failNext atomic.Bool
}

func (s *flakyStore) Save(m Manifest) error {
	if s.failNext.CompareAndSwap(true, false) {
		return errors.New("injected manifest failure")
	}
	return s.ManifestStore.Save(m)
}

func TestFailedManifestSaveLeavesTabletUsable(t *testing.T) {
	var store *flakyStore
	e := newEnv(t, func(o *Options) {
		store = &flakyStore{ManifestStore: NewFileStore(o.FS, "tablets/t1/MANIFEST")}
		o.Store = store
	})
	for i := 0; i < 20; i++ {
		e.mutate(fmt.Sprintf("r%02d", i), SetAt("f", "q", 1, b("v")))
	}
	store.failNext.Store(true)
	if err := e.tab.MinorCompaction(); err == nil {
		t.Fatal("expected the injected failure")
	}
	if got := e.read("r07", all); got != "f:q@1=v" {
		t.Errorf("data unreadable after a failed compaction: %q", got)
	}
	if err := e.tab.MinorCompaction(); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if len(e.tab.SSTables()) != 1 {
		t.Errorf("SSTables = %v", e.tab.SSTables())
	}
	e.reopen()
	if got := e.read("r07", all); got != "f:q@1=v" {
		t.Errorf("after reopen: %q", got)
	}
}

func TestManifestRoundTripAndCorruption(t *testing.T) {
	fs, _ := gfs.NewLocal(t.TempDir())
	s := NewFileStore(fs, "m/MANIFEST")
	if _, ok, err := s.Load(); ok || err != nil {
		t.Fatalf("empty store: ok=%v err=%v", ok, err)
	}
	in := Manifest{Table: "t", StartRow: []byte("a\xff"), EndRow: []byte("z"), SSTables: []string{"x", "y"}, Redo: map[string]uint64{"logs/a": 7}, NextFile: 3}
	if err := s.Save(in); err != nil {
		t.Fatal(err)
	}
	out, ok, err := s.Load()
	if err != nil || !ok || fmt.Sprint(out) != fmt.Sprint(in) {
		t.Fatalf("round trip: %+v ok=%v err=%v", out, ok, err)
	}
	w, _ := fs.Create("m/MANIFEST")
	w.Write([]byte("garbage that is not a manifest"))
	w.Close()
	if _, _, err := s.Load(); err == nil {
		t.Error("corrupt manifest accepted")
	}
}

func TestReopenWithDifferentRangeIsRejected(t *testing.T) {
	e := newEnv(t, func(o *Options) { o.StartRow, o.EndRow = "a", "m" })
	e.mutate("b", Set("f", "q", b("x")))
	e.tab.MinorCompaction()
	e.shutdown()
	log, _ := commitlog.Open(e.fs, "log", commitlog.Options{})
	defer log.Close()
	o := e.opts
	o.Log, o.EndRow = log, "z"
	if _, err := Open(o); err == nil {
		t.Error("manifest for [a,m) opened as [a,z)")
	}
}

// ---- background compaction --------------------------------------------------

func TestBackgroundCompactionBoundsSSTables(t *testing.T) {
	e := newEnv(t, func(o *Options) {
		o.AutoCompact = true
		o.MemtableBytes = 4 << 10
		o.Policy = PaperPolicy{MemtableBytes: 4 << 10, MaxSSTables: 3, MergeWidth: 2}
	})
	val := make([]byte, 200)
	for i := 0; i < 1500; i++ {
		row := fmt.Sprintf("row%05d", i%400)
		e.mutate(row, Set("f", "q", val))
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if n := len(e.tab.SSTables()); n <= 3 && e.tab.Stats.MinorCompacts.Load() > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if n := len(e.tab.SSTables()); n > 3 {
		t.Errorf("%d SSTables; merging compactions should hold it to 3", n)
	}
	if e.tab.Stats.MinorCompacts.Load() == 0 || e.tab.Stats.MergeCompacts.Load() == 0 {
		t.Errorf("minor=%d merge=%d; expected both to have run", e.tab.Stats.MinorCompacts.Load(), e.tab.Stats.MergeCompacts.Load())
	}
	for i := 0; i < 400; i++ {
		if got := e.read(fmt.Sprintf("row%05d", i), ReadOptions{}); got == "" {
			t.Fatalf("row %d vanished", i)
		}
	}
}

func TestPaperPolicy(t *testing.T) {
	p := PaperPolicy{MemtableBytes: 100, MaxSSTables: 4, MergeWidth: 3, MajorInterval: time.Hour}
	ssts := func(n int) []SSTInfo { return make([]SSTInfo, n) }
	cases := []struct {
		name string
		st   PolicyState
		want Action
	}{
		{"idle", PolicyState{MemtableBytes: 10, SSTables: ssts(2)}, Action{}},
		{"memtable full", PolicyState{MemtableBytes: 100, SSTables: ssts(2)}, Action{Kind: ActionMinor}},
		{"too many SSTables", PolicyState{MemtableBytes: 10, SSTables: ssts(5)}, Action{Kind: ActionMerge, Lo: 0, Hi: 3}},
		{"merge before flush", PolicyState{MemtableBytes: 100, SSTables: ssts(5)}, Action{Kind: ActionMerge, Lo: 0, Hi: 3}},
		{"major due", PolicyState{SinceMajor: 2 * time.Hour, SSTables: ssts(2)}, Action{Kind: ActionMajor}},
		{"major with one SSTable is pointless", PolicyState{SinceMajor: 2 * time.Hour, SSTables: ssts(1)}, Action{}},
	}
	for _, c := range cases {
		if got := p.Pick(c.st); got != c.want {
			t.Errorf("%s: got %+v want %+v", c.name, got, c.want)
		}
	}
}

// ---- model-based test -------------------------------------------------------

type modelCol struct{ puts map[int64]string }

type model struct {
	cols   map[[3]string]*modelCol // row, family, qualifier
	delCol map[[3]string]int64
	delFam map[[2]string]int64
	delRow map[string]int64
	pol    map[string]FamilyPolicy
}

func newModel(pol map[string]FamilyPolicy) *model {
	return &model{
		cols: map[[3]string]*modelCol{}, delCol: map[[3]string]int64{},
		delFam: map[[2]string]int64{}, delRow: map[string]int64{}, pol: pol,
	}
}

func raise[K comparable](m map[K]int64, k K, ts int64) {
	if cur, ok := m[k]; !ok || ts > cur {
		m[k] = ts
	}
}

func (m *model) set(row, fam, q string, ts int64, v string) {
	k := [3]string{row, fam, q}
	if m.cols[k] == nil {
		m.cols[k] = &modelCol{puts: map[int64]string{}}
	}
	m.cols[k].puts[ts] = v
}

func (m *model) read(row string) string {
	var keys [][3]string
	for k := range m.cols {
		if k[0] == row {
			keys = append(keys, k)
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i][1] != keys[j][1] {
			return keys[i][1] < keys[j][1]
		}
		return keys[i][2] < keys[j][2]
	})
	var out []cell.Cell
	for _, k := range keys {
		var tss []int64
		for ts := range m.cols[k].puts {
			covered := false
			if d, ok := m.delRow[row]; ok && ts <= d {
				covered = true
			}
			if d, ok := m.delFam[[2]string{row, k[1]}]; ok && ts <= d {
				covered = true
			}
			if d, ok := m.delCol[k]; ok && ts <= d {
				covered = true
			}
			if !covered {
				tss = append(tss, ts)
			}
		}
		sort.Slice(tss, func(i, j int) bool { return tss[i] > tss[j] })
		if n := m.pol[k[1]].MaxVersions; n > 0 && len(tss) > n {
			tss = tss[:n]
		}
		for _, ts := range tss {
			out = append(out, cell.Cell{Key: cell.Key{Row: row, Family: k[1], Qualifier: k[2], Timestamp: ts}, Value: b(m.cols[k].puts[ts])})
		}
	}
	return dump(out)
}

func TestModelBased(t *testing.T) {
	for seed := int64(1); seed <= 4; seed++ {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			rnd := rand.New(rand.NewSource(seed))
			e := newEnv(t, nil)
			m := newModel(e.opts.Families)
			rows := []string{"", "a", "b", "b\x00", "c", "row-d"}
			fams := []string{"f", "g", "contents"}
			quals := []string{"", "x", "y"}
			ts := int64(0)
			next := func() int64 { ts++; return ts }
			check := func(row string) {
				t.Helper()
				if got, want := e.read(row, all), m.read(row); got != want {
					t.Fatalf("row %q diverged\n tablet: %s\n  model: %s", row, got, want)
				}
			}
			for op := 0; op < 1200; op++ {
				row, fam, q := rows[rnd.Intn(len(rows))], fams[rnd.Intn(len(fams))], quals[rnd.Intn(len(quals))]
				switch r := rnd.Intn(100); {
				case r < 55:
					v, t0 := fmt.Sprintf("v%d", op), next()
					e.mutate(row, SetAt(fam, q, t0, b(v)))
					m.set(row, fam, q, t0, v)
				case r < 65:
					t0 := next()
					e.mutate(row, DeleteColumnAt(fam, q, t0))
					raise(m.delCol, [3]string{row, fam, q}, t0)
				case r < 71:
					t0 := next()
					e.mutate(row, DeleteFamilyAt(fam, t0))
					raise(m.delFam, [2]string{row, fam}, t0)
				case r < 74:
					t0 := next()
					e.mutate(row, DeleteRowAt(t0))
					raise(m.delRow, row, t0)
				case r < 82: // a multi-operation mutation, applied atomically
					t0, t1 := next(), next()
					v := fmt.Sprintf("m%d", op)
					e.mutate(row, SetAt(fam, q, t0, b(v)), DeleteColumnAt(fam, "x", t1))
					m.set(row, fam, q, t0, v)
					raise(m.delCol, [3]string{row, fam, "x"}, t1)
				case r < 88:
					if err := e.tab.MinorCompaction(); err != nil {
						t.Fatal(err)
					}
				case r < 92:
					if n := len(e.tab.SSTables()); n > 1 {
						if err := e.tab.MergingCompaction(0, 1+rnd.Intn(n)); err != nil {
							t.Fatal(err)
						}
					}
				case r < 95:
					if err := e.tab.MajorCompaction(); err != nil {
						t.Fatal(err)
					}
				case r < 97:
					e.reopen()
				}
				check(row)
			}
			for _, row := range rows {
				check(row)
			}
			// A scan must agree with per-row reads.
			var scanned []cell.Cell
			e.tab.Scan("", "", all, 0, func(c cell.Cell) bool { scanned = append(scanned, c); return true })
			var want []string
			for _, row := range rows {
				if s := m.read(row); s != "" {
					want = append(want, s)
				}
			}
			sort.Strings(want) // rows are listed in key order below; compare as sets of rows
			var got []string
			cur, buf := "", []cell.Cell(nil)
			flush := func() {
				if len(buf) > 0 {
					got = append(got, dump(buf))
					buf = nil
				}
			}
			for _, c := range scanned {
				if c.Key.Row != cur {
					flush()
					cur = c.Key.Row
				}
				buf = append(buf, c)
			}
			flush()
			sort.Strings(got)
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Errorf("scan diverged from model:\n got %v\nwant %v", got, want)
			}
		})
	}
}

// ---- benchmarks -------------------------------------------------------------

func benchTablet(b *testing.B) (*Tablet, func()) {
	fs, _ := gfs.NewLocal(b.TempDir())
	log, _ := commitlog.Open(fs, "log", commitlog.Options{NoSync: true})
	tab, err := Open(Options{Table: "t", FS: fs, Dir: "t1", Log: log, SSTable: sstable.WriterOptions{}})
	if err != nil {
		b.Fatal(err)
	}
	return tab, func() { tab.Close(); log.Close() }
}

func BenchmarkMutate(b *testing.B) {
	tab, done := benchTablet(b)
	defer done()
	val := make([]byte, 1000)
	b.SetBytes(1000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tab.Mutate(fmt.Sprintf("row%09d", i), []Mutation{Set("f", "q", val)})
	}
}

func BenchmarkReadFromMemtable(b *testing.B) {
	tab, done := benchTablet(b)
	defer done()
	for i := 0; i < 10000; i++ {
		tab.Mutate(fmt.Sprintf("row%06d", i), []Mutation{Set("f", "q", make([]byte, 1000))})
	}
	rnd := rand.New(rand.NewSource(1))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tab.Read(fmt.Sprintf("row%06d", rnd.Intn(10000)), ReadOptions{})
	}
}

func BenchmarkReadFromSSTable(b *testing.B) {
	tab, done := benchTablet(b)
	defer done()
	for i := 0; i < 10000; i++ {
		tab.Mutate(fmt.Sprintf("row%06d", i), []Mutation{Set("f", "q", make([]byte, 1000))})
	}
	tab.MinorCompaction()
	rnd := rand.New(rand.NewSource(1))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tab.Read(fmt.Sprintf("row%06d", rnd.Intn(10000)), ReadOptions{})
	}
}
