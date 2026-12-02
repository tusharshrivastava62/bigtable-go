package metadata

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/lockservice"
)

func TestRowKeyOrdering(t *testing.T) {
	// Every METADATA descriptor sorts below every user descriptor, which is what
	// makes the root tablet's range ["", "\x02") hold exactly the METADATA ones.
	metaLast := RowKey(MetadataTable, "")
	for _, tbl := range []string{"a", "webtable", "METADATAX", "\xff", "Z"} {
		if !(metaLast < RowKey(tbl, "") && metaLast < RowKey(tbl, "zzz") && RowKey(tbl, "") > RowKey(tbl, "\xff\xff")) {
			t.Errorf("table %q: ordering broken", tbl)
		}
	}
	if !(RowKey(MetadataTable, "") < RootTabletEnd && RowKey("a", "") >= RootTabletEnd) {
		t.Error("RootTabletEnd must separate METADATA descriptors from user descriptors")
	}
	// Within a table: bounded tablets by end row, the unbounded one last.
	if !(RowKey("t", "a") < RowKey("t", "b") && RowKey("t", "b") < RowKey("t", "")) {
		t.Error("tablets of one table must sort by end row, unbounded last")
	}
	// A table's descriptors are contiguous and do not include a longer name's.
	s, e := TableKeys("web")
	for _, k := range []string{RowKey("web", ""), RowKey("web", "x"), RowKey("web", "\xff")} {
		if k < s || k >= e {
			t.Errorf("%q outside the key range of its table", k)
		}
	}
	for _, k := range []string{RowKey("web2", "x"), RowKey("web\x04", ""), RowKey("we", "")} {
		if k >= s && k < e {
			t.Errorf("%q wrongly inside the key range of table web", k)
		}
	}
}

func TestParseRowKeyRoundTrip(t *testing.T) {
	for _, c := range []struct{ table, end string }{
		{"webtable", ""}, {"webtable", "com.google"}, {MetadataTable, "\x02webtable"}, {"t", "a\x00b"}, {"t", "\xff"},
	} {
		table, end, err := ParseRowKey(RowKey(c.table, c.end))
		if err != nil || table != c.table || end != c.end {
			t.Errorf("%+v -> %q %q %v", c, table, end, err)
		}
	}
	for _, bad := range []string{"", "x", "\x03t\x00\x01", "\x02t", "\x02t\x00", "\x02t\x00\x02extra", "\x02t\x00\x07"} {
		if _, _, err := ParseRowKey(bad); err == nil {
			t.Errorf("%q should not parse", bad)
		}
	}
}

func TestValidateTableName(t *testing.T) {
	for _, bad := range []string{"", MetadataTable, "a\x00b", "a\x01", "a\x02", "a/b", strings.Repeat("x", 257)} {
		if ValidateTableName(bad) == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	if err := ValidateTableName("webtable"); err != nil {
		t.Error(err)
	}
}

// The first descriptor at or after LookupKey(table,row) must be the tablet that
// contains row, for any partition of the row space.
func TestLookupKeyFindsContainingTablet(t *testing.T) {
	rnd := rand.New(rand.NewSource(5))
	alphabet := []string{"a", "b", "c", "\x00", "\xff", ""}
	randRow := func() string {
		var sb strings.Builder
		for i := 0; i < rnd.Intn(4); i++ {
			sb.WriteString(alphabet[rnd.Intn(len(alphabet))])
		}
		return sb.String()
	}
	for trial := 0; trial < 200; trial++ {
		ends := map[string]bool{}
		for i := 0; i < 1+rnd.Intn(8); i++ {
			if e := randRow(); e != "" {
				ends[e] = true
			}
		}
		var sorted []string
		for e := range ends {
			sorted = append(sorted, e)
		}
		sort.Strings(sorted)
		var keys []string
		for _, e := range sorted {
			keys = append(keys, RowKey("tbl", e))
		}
		keys = append(keys, RowKey("tbl", ""))
		other := RowKey("tbl2", "") // a neighbouring table must never be returned
		all := append(append([]string(nil), keys...), other)
		sort.Strings(all)
		for i := 0; i < 30; i++ {
			row := randRow()
			lk := LookupKey("tbl", row)
			j := sort.SearchStrings(all, lk)
			if j == len(all) {
				t.Fatalf("no descriptor at or after the lookup key for %q", row)
			}
			table, end, err := ParseRowKey(all[j])
			if err != nil || table != "tbl" {
				t.Fatalf("lookup of %q landed on %q (%v)", row, all[j], err)
			}
			if end != "" && !(row < end) {
				t.Fatalf("row %q is not below the tablet end %q", row, end)
			}
			// And it is the smallest such end.
			for _, e := range sorted {
				if row < e && e < end {
					t.Fatalf("row %q should be in the tablet ending at %q, not %q", row, e, end)
				}
			}
		}
	}
}

func TestParseRowChecksConsistency(t *testing.T) {
	d := Descriptor{Table: "t", Start: "a", End: "m", Server: "s1:1", SSTables: []string{"x.sst", "y.sst"}, Redo: map[string]uint64{"logs/a": 9, "logs/b": 0}, NextFile: 4}
	row := Row{Key: d.Key(), Columns: map[string][]byte{
		Column(FamilyTablet, QualMeta): d.EncodeMeta(), Column(FamilyLoc, QualServer): []byte("s1:1"),
	}}
	got, err := ParseRow(row)
	if err != nil || fmt.Sprint(got) != fmt.Sprint(d) {
		t.Fatalf("round trip: %+v %v", got, err)
	}
	wrong := Row{Key: RowKey("t", "zzz"), Columns: row.Columns}
	if _, err := ParseRow(wrong); err == nil {
		t.Error("a descriptor stored under the wrong key was accepted")
	}
	if _, err := ParseRow(Row{Key: d.Key()}); !errors.Is(err, ErrNoDescriptor) {
		t.Errorf("row without a description: %v", err)
	}
	if _, err := ParseRow(Row{Key: d.Key(), Columns: map[string][]byte{Column(FamilyTablet, QualMeta): []byte("garbage")}}); err == nil {
		t.Error("garbage description accepted")
	}
	unassigned := Row{Key: d.Key(), Columns: map[string][]byte{Column(FamilyTablet, QualMeta): d.EncodeMeta()}}
	if g, err := ParseRow(unassigned); err != nil || g.Server != "" {
		t.Errorf("unassigned: %+v %v", g, err)
	}
}

// ---- the locator over a simulated cluster -----------------------------------

type simTablet struct {
	start, end string // METADATA row-key range
}

// simCluster is a fake set of tablet servers holding METADATA tablets.
type simCluster struct {
	mu     sync.Mutex
	rows   []Row                  // all of METADATA, sorted by key
	serves map[string][]simTablet // server address -> METADATA tablets it serves
	calls  map[string]int
	fail   map[string]error // server -> error to return
}

func (s *simCluster) Rows(ctx context.Context, server, start string, limit int) ([]Row, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls[server]++
	if err := s.fail[server]; err != nil {
		return nil, err
	}
	for _, tb := range s.serves[server] {
		if start >= tb.start && (tb.end == "" || start < tb.end) {
			var out []Row
			for _, r := range s.rows {
				if r.Key < start {
					continue
				}
				if tb.end != "" && r.Key >= tb.end {
					break
				}
				out = append(out, r)
				if len(out) == limit {
					break
				}
			}
			return out, nil
		}
	}
	return nil, ErrStale
}

func (s *simCluster) totalCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, c := range s.calls {
		n += c
	}
	return n
}

func (s *simCluster) put(d Descriptor) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := Row{Key: d.Key(), Columns: map[string][]byte{Column(FamilyTablet, QualMeta): d.EncodeMeta()}}
	if d.Server != "" {
		row.Columns[Column(FamilyLoc, QualServer)] = []byte(d.Server)
	}
	i := sort.Search(len(s.rows), func(i int) bool { return s.rows[i].Key >= row.Key })
	if i < len(s.rows) && s.rows[i].Key == row.Key {
		s.rows[i] = row
		return
	}
	s.rows = append(s.rows, Row{})
	copy(s.rows[i+1:], s.rows[i:])
	s.rows[i] = row
}

type world struct {
	sim      *simCluster
	lock     *lockservice.LocalStore
	loc      *Locator
	userEnds []string // ends of the user table's bounded tablets, sorted
	userSrv  map[string]string
}

// newWorld builds: a root tablet on "root:1"; three more METADATA tablets on
// meta servers, split inside the user table's descriptors so that a lookup
// sometimes has to continue into the next METADATA tablet; and a user table
// "webtable" with `n` tablets spread over servers.
func newWorld(t *testing.T, n int) *world {
	t.Helper()
	lock := lockservice.NewLocalStore(lockservice.LocalOptions{})
	t.Cleanup(func() { lock.Close() })
	sim := &simCluster{serves: map[string][]simTablet{}, calls: map[string]int{}, fail: map[string]error{}}
	w := &world{sim: sim, lock: lock, userSrv: map[string]string{}}

	var ends []string
	for i := 1; i < n; i++ {
		ends = append(ends, fmt.Sprintf("row%04d", i*10))
	}
	w.userEnds = ends
	bounds := append(append([]string(nil), ends...), "")
	prev := ""
	for i, e := range bounds {
		srv := fmt.Sprintf("ts%d:1", i%4)
		w.userSrv[e] = srv
		sim.put(Descriptor{Table: "webtable", Start: prev, End: e, Server: srv})
		prev = e
	}

	// METADATA tablets: root, then splits at user descriptor keys.
	splits := []string{RowKey("webtable", ends[n/3]), RowKey("webtable", ends[2*n/3])}
	metaRanges := []simTablet{{"", RootTabletEnd}, {RootTabletEnd, splits[0]}, {splits[0], splits[1]}, {splits[1], ""}}
	servers := []string{"root:1", "meta1:1", "meta2:1", "meta3:1"}
	for i, r := range metaRanges {
		sim.serves[servers[i]] = []simTablet{r}
		sim.put(Descriptor{Table: MetadataTable, Start: r.start, End: r.end, Server: servers[i]})
	}
	if _, err := lock.Put(bg(), RootPath, []byte("root:1"), lockservice.PutOptions{}); err != nil {
		t.Fatal(err)
	}
	w.loc = NewLocator(lock, sim)
	return w
}

func bg() context.Context { return context.Background() }

// truth returns the tablet that should serve row.
func (w *world) truth(row string) Entry {
	prev := ""
	for _, e := range append(append([]string(nil), w.userEnds...), "") {
		if e == "" || row < e {
			return Entry{Table: "webtable", Start: prev, End: e, Server: w.userSrv[e]}
		}
		prev = e
	}
	panic("unreachable")
}

func TestLocateFindsTheRightTablet(t *testing.T) {
	w := newWorld(t, 60)
	rnd := rand.New(rand.NewSource(1))
	for i := 0; i < 500; i++ {
		row := fmt.Sprintf("row%04d", rnd.Intn(700))
		if rnd.Intn(10) == 0 {
			row += "\x00"
		}
		got, err := w.loc.Locate(bg(), "webtable", row)
		if err != nil {
			t.Fatalf("Locate(%q): %v", row, err)
		}
		if want := w.truth(row); got != want {
			t.Fatalf("Locate(%q) = %+v, want %+v", row, got, want)
		}
	}
}

func TestLocateCostsThreeLevelsThenIsCached(t *testing.T) {
	w := newWorld(t, 30)
	if _, err := w.loc.Locate(bg(), "webtable", "row0005"); err != nil {
		t.Fatal(err)
	}
	if got := w.loc.Stats.LockReads.Load(); got != 1 {
		t.Errorf("lock service reads = %d, want 1", got)
	}
	if w.loc.Stats.RootReads.Load() != 1 || w.loc.Stats.MetaReads.Load() != 1 {
		t.Errorf("root reads %d, METADATA reads %d; want 1 each", w.loc.Stats.RootReads.Load(), w.loc.Stats.MetaReads.Load())
	}
	before := w.sim.totalCalls()
	w.loc.Locate(bg(), "webtable", "row0005")
	w.loc.Locate(bg(), "webtable", "row0007") // same tablet
	if w.sim.totalCalls() != before {
		t.Error("a cached location must not touch the network")
	}
}

// One METADATA read caches several neighbouring tablets.
func TestPrefetchCachesNeighbours(t *testing.T) {
	w := newWorld(t, 40)
	w.loc.Locate(bg(), "webtable", "row0000")
	before := w.sim.totalCalls()
	for _, row := range []string{"row0015", "row0025", "row0035", "row0045"} {
		if _, err := w.loc.Locate(bg(), "webtable", row); err != nil {
			t.Fatal(err)
		}
	}
	if extra := w.sim.totalCalls() - before; extra != 0 {
		t.Errorf("%d extra calls; prefetch should have covered the next few tablets", extra)
	}
}

// A lookup whose answer lies in the next METADATA tablet must continue there.
func TestLocateCrossesMetadataTabletBoundary(t *testing.T) {
	w := newWorld(t, 60)
	// Pick a row whose own descriptor is the last one in its METADATA tablet, so
	// the descriptor for the next row is in the following tablet.
	boundary := w.sim.serves["meta1:1"][0].end // first key of meta2's range
	table, end, _ := ParseRowKey(boundary)
	if table != "webtable" {
		t.Fatalf("setup: boundary %q", boundary)
	}
	// A row just below the descriptor `end`: its tablet ends at `end`, which is
	// the first descriptor of meta2, but LookupKey falls in meta1.
	row := end[:len(end)-1] + string(end[len(end)-1]-1) + "~"
	got, err := w.loc.Locate(bg(), "webtable", row)
	if err != nil {
		t.Fatal(err)
	}
	if want := w.truth(row); got != want {
		t.Errorf("Locate(%q) = %+v, want %+v", row, got, want)
	}
	if reads := w.loc.Stats.MetaReads.Load(); reads != 2 {
		t.Errorf("%d METADATA reads; the first tablet had no answer, so the lookup should have continued into the next (2 reads)", reads)
	}
}

func TestStaleUserTabletIsRecoveredAfterInvalidate(t *testing.T) {
	w := newWorld(t, 30)
	old, _ := w.loc.Locate(bg(), "webtable", "row0105")
	// The tablet moves to another server.
	moved := Descriptor{Table: "webtable", Start: old.Start, End: old.End, Server: "newhome:1"}
	w.sim.put(moved)
	got, _ := w.loc.Locate(bg(), "webtable", "row0105")
	if got.Server != old.Server {
		t.Fatal("the cache should still hold the old location")
	}
	w.loc.Invalidate(got)
	fresh, err := w.loc.Locate(bg(), "webtable", "row0105")
	if err != nil || fresh.Server != "newhome:1" {
		t.Errorf("after invalidation: %+v, %v", fresh, err)
	}
}

func TestMovedMetadataTabletIsRecovered(t *testing.T) {
	w := newWorld(t, 30)
	w.loc.Locate(bg(), "webtable", "row0105")
	// The METADATA tablet that served that lookup moves; its old server stops
	// serving it, so asking it returns ErrStale.
	var oldSrv string
	for srv, tabs := range w.sim.serves {
		for _, tb := range tabs {
			key := LookupKey("webtable", "row0105")
			if key >= tb.start && (tb.end == "" || key < tb.end) && srv != "root:1" {
				oldSrv = srv
			}
		}
	}
	tb := w.sim.serves[oldSrv][0]
	delete(w.sim.serves, oldSrv)
	w.sim.serves["meta-new:1"] = []simTablet{tb}
	w.sim.put(Descriptor{Table: MetadataTable, Start: tb.start, End: tb.end, Server: "meta-new:1"})

	// Force the user-tablet lookup to go back to METADATA.
	w.loc.mu.Lock()
	w.loc.user["webtable"] = &tabletCache{}
	w.loc.mu.Unlock()
	got, err := w.loc.Locate(bg(), "webtable", "row0105")
	if err != nil {
		t.Fatal(err)
	}
	if want := w.truth("row0105"); got != want {
		t.Errorf("= %+v, want %+v", got, want)
	}
}

func TestMovedRootTabletRereadsTheLockService(t *testing.T) {
	w := newWorld(t, 30)
	w.loc.Locate(bg(), "webtable", "row0005")
	// The root tablet moves to another server and the lock service file says so.
	w.sim.serves["root-new:1"] = w.sim.serves["root:1"]
	delete(w.sim.serves, "root:1")
	w.lock.Put(bg(), RootPath, []byte("root-new:1"), lockservice.PutOptions{})
	w.loc.mu.Lock()
	w.loc.meta = tabletCache{}
	w.loc.user = map[string]*tabletCache{}
	w.loc.mu.Unlock()

	lockReads := w.loc.Stats.LockReads.Load()
	got, err := w.loc.Locate(bg(), "webtable", "row0105")
	if err != nil {
		t.Fatal(err)
	}
	if want := w.truth("row0105"); got != want {
		t.Errorf("= %+v, want %+v", got, want)
	}
	if w.loc.Stats.LockReads.Load() == lockReads {
		t.Error("the lock service file was not consulted again")
	}
}

// The root tablet's descriptor row may be stale (its location is being updated
// through the very tablet it describes). The lock service is authoritative.
func TestRootTabletLocationComesFromTheLockService(t *testing.T) {
	w := newWorld(t, 20)
	// METADATA's own row for the root tablet names a server that is wrong.
	w.sim.put(Descriptor{Table: MetadataTable, Start: "", End: RootTabletEnd, Server: "stale-root:1"})
	got, err := w.loc.Locate(bg(), MetadataTable, RowKey(MetadataTable, ""))
	if err != nil || got.Server != "root:1" {
		t.Errorf("root tablet located at %q (%v); the lock service says root:1", got.Server, err)
	}
}

// After a split the descriptor that now describes the right child still records
// the parent's start until it is tidied. One lookup returning both children must
// not let the stale start evict the left child from the cache.
func TestImpliedStartAfterASplit(t *testing.T) {
	w := newWorld(t, 20)
	// Split the tablet ["row0050","row0060") at row0055 by adding only the left
	// child's row. The existing row still says its start is row0050.
	w.sim.put(Descriptor{Table: "webtable", Start: "row0050", End: "row0055", Server: "left:1"})
	left, err := w.loc.Locate(bg(), "webtable", "row0052")
	if err != nil || left.Server != "left:1" || left.End != "row0055" {
		t.Fatalf("left child: %+v %v", left, err)
	}
	right, err := w.loc.Locate(bg(), "webtable", "row0057")
	if err != nil || right.Start != "row0055" || right.End != "row0060" {
		t.Fatalf("right child: %+v %v (its start is implied by the left child's end)", right, err)
	}
	if again, _ := w.loc.Locate(bg(), "webtable", "row0052"); again.Server != "left:1" {
		t.Errorf("the left child was evicted by the right child's stale start: %+v", again)
	}
}

func TestUnknownTable(t *testing.T) {
	w := newWorld(t, 20)
	if _, err := w.loc.Locate(bg(), "nosuchtable", "x"); !errors.Is(err, ErrNoSuchTable) {
		t.Errorf("err = %v", err)
	}
	// Names that sort before and after the real one, in case of off-by-one.
	for _, name := range []string{"a", "zzz", "webtabl", "webtablez"} {
		if _, err := w.loc.Locate(bg(), name, "x"); !errors.Is(err, ErrNoSuchTable) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func TestUnassignedTabletIsNotCached(t *testing.T) {
	w := newWorld(t, 20)
	w.sim.put(Descriptor{Table: "webtable", Start: "row0010", End: "row0020"}) // no server
	ctx, cancel := context.WithTimeout(bg(), 200*time.Millisecond)
	defer cancel()
	if _, err := w.loc.Locate(ctx, "webtable", "row0015"); err == nil {
		t.Error("an unassigned tablet cannot be located")
	}
	// Once it is assigned, lookups succeed.
	w.sim.put(Descriptor{Table: "webtable", Start: "row0010", End: "row0020", Server: "ts9:1"})
	got, err := w.loc.Locate(bg(), "webtable", "row0015")
	if err != nil || got.Server != "ts9:1" {
		t.Errorf("after assignment: %+v %v", got, err)
	}
}

func TestLocateMetadataTableItself(t *testing.T) {
	w := newWorld(t, 20)
	got, err := w.loc.Locate(bg(), MetadataTable, RowKey("webtable", "row0050"))
	if err != nil || got.Table != MetadataTable || !got.Contains(RowKey("webtable", "row0050")) {
		t.Errorf("= %+v, %v", got, err)
	}
	root, err := w.loc.Locate(bg(), MetadataTable, RowKey(MetadataTable, ""))
	if err != nil || root.Start != "" || root.End != RootTabletEnd || root.Server != "root:1" {
		t.Errorf("root tablet = %+v, %v", root, err)
	}
}

func TestLocateHonorsContext(t *testing.T) {
	w := newWorld(t, 20)
	w.sim.fail["root:1"] = errors.New("root unreachable")
	ctx, cancel := context.WithTimeout(bg(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := w.loc.Locate(ctx, "webtable", "row0005"); err == nil {
		t.Fatal("expected an error")
	}
	if time.Since(start) > 2*time.Second {
		t.Error("Locate ignored its deadline")
	}
}

func TestTabletCache(t *testing.T) {
	var c tabletCache
	c.insert([]Entry{{Start: "", End: "g", Server: "a"}, {Start: "g", End: "p", Server: "b"}, {Start: "p", End: "", Server: "c"}})
	for row, want := range map[string]string{"": "a", "f": "a", "g": "b", "oz": "b", "p": "c", "zzz": "c"} {
		if e, ok := c.find(row); !ok || e.Server != want {
			t.Errorf("find(%q) = %+v %v, want %s", row, e, ok, want)
		}
	}
	// A split replaces the overlapping parent.
	c.insert([]Entry{{Start: "g", End: "k", Server: "b"}, {Start: "k", End: "p", Server: "d"}})
	if e, _ := c.find("m"); e.Server != "d" {
		t.Errorf("after a split: %+v", e)
	}
	if len(c.entries) != 4 {
		t.Errorf("entries = %d, want 4", len(c.entries))
	}
	c.remove(Entry{Start: "k", End: "p", Server: "d"})
	if _, ok := c.find("m"); ok {
		t.Error("removed entry still found")
	}
}
