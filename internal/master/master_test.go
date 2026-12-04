package master_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	"github.com/tusharshrivastava62/bigtable-go/internal/cluster"
	"github.com/tusharshrivastava62/bigtable-go/internal/master"
	"github.com/tusharshrivastava62/bigtable-go/internal/metadata"
	pb "github.com/tusharshrivastava62/bigtable-go/internal/proto"
	"github.com/tusharshrivastava62/bigtable-go/internal/sstable"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
	"github.com/tusharshrivastava62/bigtable-go/internal/tabletserver"
)

func ctxFor(t testing.TB, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func eventually(t testing.TB, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, what)
}

func start(t *testing.T, opts cluster.Options) *cluster.Cluster {
	t.Helper()
	opts.Dir = t.TempDir()
	if opts.SessionTTL == 0 {
		opts.SessionTTL = 600 * time.Millisecond
	}
	c, err := cluster.Start(ctxFor(t, 30*time.Second), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

var families = []cluster.FamilySpec{{Name: "anchor"}, {Name: "contents", MaxVersions: 3}}

func setCell(fam, q, v string) []tablet.Mutation {
	return []tablet.Mutation{tablet.Set(fam, q, []byte(v))}
}

func rowName(i int) string { return fmt.Sprintf("%c%04d", 'a'+rune(i%26), i) }

// allAssigned waits until the active master has every tablet on a live server.
func allAssigned(t *testing.T, c *cluster.Cluster, timeout time.Duration) {
	t.Helper()
	eventually(t, timeout, "every tablet to be assigned", func() bool {
		m := c.ActiveMaster()
		if m == nil {
			return false
		}
		as := m.Assignments()
		if len(as) == 0 {
			return false
		}
		live := map[string]bool{}
		for _, id := range m.LiveServers() {
			live[id] = true
		}
		for _, a := range as {
			if !live[a.Server] {
				return false
			}
		}
		return true
	})
}

// ---------------------------------------------------------------------------

func TestMasterBootstrapsAndCreatesTables(t *testing.T) {
	c := start(t, cluster.Options{Servers: 3})
	ctx := ctxFor(t, 30*time.Second)
	if err := c.CreateTable(ctx, "webtable", families, []string{"h", "p"}); err != nil {
		t.Fatal(err)
	}
	m := c.ActiveMaster()
	allAssigned(t, c, 10*time.Second)

	// METADATA has a root tablet, another METADATA tablet, and the table's three.
	var meta, user int
	for _, a := range m.Assignments() {
		if a.Table == metadata.MetadataTable {
			meta++
		} else {
			user++
		}
	}
	if meta != 2 || user != 3 {
		t.Errorf("assignments: %d METADATA tablets and %d webtable tablets, want 2 and 3", meta, user)
	}
	// The tablets are spread over the servers.
	for _, s := range c.Servers {
		if len(s.Tablets()) == 0 {
			t.Errorf("%s holds nothing", s.ID())
		}
	}
	for i := 0; i < 60; i++ {
		if _, err := c.Client.Mutate(ctx, "webtable", rowName(i), setCell("anchor", "q", fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	if cs, err := c.Client.Read(ctx, "webtable", rowName(7), tablet.ReadOptions{}); err != nil || len(cs) != 1 {
		t.Errorf("Read: %v %v", cs, err)
	}

	// Creating it again, or with a bad name, is refused with the right codes.
	mc, closeConn, err := master.Connect(ctx, c.Lock)
	if err != nil {
		t.Fatal(err)
	}
	defer closeConn()
	if _, err := mc.CreateTable(ctx, &pb.CreateTableRequest{Table: "webtable"}); status.Code(err) != codes.AlreadyExists {
		t.Errorf("duplicate table: %v", err)
	}
	if _, err := mc.CreateTable(ctx, &pb.CreateTableRequest{Table: "bad/name"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("bad name: %v", err)
	}
	if _, err := mc.CreateTable(ctx, &pb.CreateTableRequest{Table: "t2", SplitRows: []string{"b", "b"}}); status.Code(err) == codes.OK {
		t.Error("duplicate split rows accepted")
	}
}

func TestOnlyTheActiveMasterServes(t *testing.T) {
	c := start(t, cluster.Options{Servers: 2, Masters: 2})
	ctx := ctxFor(t, 20*time.Second)
	active := c.ActiveMaster()
	var standby *master.Master
	for _, m := range c.Masters {
		if m != active {
			standby = m
		}
	}
	if standby.Active() {
		t.Fatal("two active masters")
	}
	f, _ := c.Lock.Get(ctx, metadata.MasterInfoPath)
	if string(f.Data) != active.Addr() {
		t.Errorf("master-info names %s, not the active master %s", f.Data, active.Addr())
	}
}

// A new master finds the cluster as it is: it must not reassign tablets that are
// being served.
func TestStandbyTakesOverWithoutDisturbingTablets(t *testing.T) {
	c := start(t, cluster.Options{Servers: 3, Masters: 2})
	ctx := ctxFor(t, 60*time.Second)
	if err := c.CreateTable(ctx, "webtable", families, []string{"h", "p"}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 40; i++ {
		c.Client.Mutate(ctx, "webtable", rowName(i), setCell("anchor", "q", fmt.Sprint(i)))
	}
	old := c.ActiveMaster()
	oldToken := old.Token()
	before := old.Assignments()
	old.Crash()

	var next *master.Master
	eventually(t, 15*time.Second, "the standby to become active", func() bool {
		next = c.ActiveMaster()
		return next != nil && next != old
	})
	if next.Token() <= oldToken {
		t.Errorf("fencing token %d did not increase over %d", next.Token(), oldToken)
	}
	if n := next.Stats.Assigns.Load(); n != 0 {
		t.Errorf("the new master reassigned %d tablets that were already being served", n)
	}
	after := next.Assignments()
	if fmt.Sprint(before) != fmt.Sprint(after) {
		t.Errorf("the new master's view differs:\n before %v\n  after %v", before, after)
	}
	// Writes never stopped being possible, and the new master works.
	if _, err := c.Client.Mutate(ctx, "webtable", "zzzz", setCell("anchor", "q", "late")); err != nil {
		t.Errorf("write after the failover: %v", err)
	}
	if err := c.CreateTable(ctx, "second", families, nil); err != nil {
		t.Errorf("CreateTable through the new master: %v", err)
	}
}

// A master that has been replaced must not be able to assign tablets, even if it
// has not noticed.
func TestTabletServersRefuseAStaleMaster(t *testing.T) {
	c := start(t, cluster.Options{Servers: 2, Masters: 2})
	ctx := ctxFor(t, 30*time.Second)
	c.CreateTable(ctx, "webtable", families, nil)
	old := c.ActiveMaster()
	staleToken := old.Token()
	old.Crash()
	eventually(t, 15*time.Second, "a new master", func() bool { a := c.ActiveMaster(); return a != nil && a != old })

	srv := c.Servers[0]
	err := c.Assign(ctx, srv.Addr(), metadata.Descriptor{Table: "webtable", Start: "", End: "zzz"}, staleToken)
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "replaced") {
		t.Errorf("an assignment from the old master: %v, want refusal", err)
	}
	if err := c.Assign(ctx, srv.Addr(), metadata.Descriptor{Table: "webtable", Start: "", End: "zzz"}, c.ActiveMaster().Token()); err != nil {
		t.Errorf("an assignment from the current master: %v", err)
	}
}

// ---- server death --------------------------------------------------------------------

// The tablets of a server that dies are reassigned, and writes the dead server
// had acknowledged but not yet flushed come back from its commit log.
func TestDeadServersTabletsAreReassignedAndRecovered(t *testing.T) {
	c := start(t, cluster.Options{Servers: 3})
	ctx := ctxFor(t, 60*time.Second)
	if err := c.CreateTable(ctx, "webtable", families, []string{"h", "p"}); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{}
	for i := 0; i < 90; i++ {
		row := rowName(i)
		if _, err := c.Client.Mutate(ctx, "webtable", row, setCell("anchor", "q", fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
		want[row] = fmt.Sprint(i)
	}
	// Flush half, so recovery needs both SSTables and a commit log.
	for _, s := range c.Servers {
		s.FlushTablets()
	}
	for i := 90; i < 180; i++ {
		row := rowName(i)
		c.Client.Mutate(ctx, "webtable", row, setCell("anchor", "q", fmt.Sprint(i)))
		want[row] = fmt.Sprint(i)
	}

	// Kill the server holding the most webtable tablets.
	victim := c.Servers[0]
	for _, s := range c.Servers {
		if count(s, "webtable") > count(victim, "webtable") {
			victim = s
		}
	}
	m := c.ActiveMaster()
	victim.Crash()
	eventually(t, 15*time.Second, "the master to notice and reassign", func() bool {
		if m.Stats.ServersLost.Load() == 0 {
			return false
		}
		for _, a := range m.Assignments() {
			if a.Server == victim.ID() || a.Server == "" {
				return false
			}
		}
		return true
	})

	missing := 0
	for row, v := range want {
		cs, err := c.Client.Read(ctx, "webtable", row, tablet.ReadOptions{})
		if err != nil || len(cs) != 1 || string(cs[0].Value) != v {
			missing++
		}
	}
	if missing != 0 {
		t.Errorf("%d of %d acknowledged writes missing after the server died", missing, len(want))
	}
	// And the tablets keep working: more writes, then a second death.
	for i := 180; i < 210; i++ {
		row := rowName(i)
		if _, err := c.Client.Mutate(ctx, "webtable", row, setCell("anchor", "q", fmt.Sprint(i))); err != nil {
			t.Fatalf("write after recovery: %v", err)
		}
		want[row] = fmt.Sprint(i)
	}
}

func count(s *tabletserver.Server, table string) int {
	n := 0
	for _, ti := range s.Tablets() {
		if ti.Table == table {
			n++
		}
	}
	return n
}

// Losing the server that holds the root tablet is the hardest case: nothing can
// be looked up until the root is served again.
func TestRootServerDying(t *testing.T) {
	c := start(t, cluster.Options{Servers: 3})
	ctx := ctxFor(t, 60*time.Second)
	if err := c.CreateTable(ctx, "webtable", families, []string{"m"}); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{}
	for i := 0; i < 80; i++ {
		row := rowName(i)
		c.Client.Mutate(ctx, "webtable", row, setCell("anchor", "q", fmt.Sprint(i)))
		want[row] = fmt.Sprint(i)
	}
	var rootHost *tabletserver.Server
	for _, s := range c.Servers {
		for _, ti := range s.Tablets() {
			if ti.Table == metadata.MetadataTable && ti.Start == "" {
				rootHost = s
			}
		}
	}
	rootHost.Crash()

	// A client that has never looked anything up must still get through, which
	// needs the lock service's root pointer to have moved.
	fresh := newClient(c)
	defer fresh.Close()
	var lastErr error
	eventually(t, 20*time.Second, "lookups to work again", func() bool {
		_, lastErr = fresh.Read(ctx, "webtable", rowName(3), tablet.ReadOptions{})
		return lastErr == nil
	})
	missing := 0
	for row, v := range want {
		cs, err := fresh.Read(ctx, "webtable", row, tablet.ReadOptions{})
		if err != nil || len(cs) != 1 || string(cs[0].Value) != v {
			missing++
		}
	}
	if missing != 0 {
		t.Errorf("%d of %d rows missing after the root server died", missing, len(want))
	}
	if f, _ := c.Lock.Get(ctx, metadata.RootPath); string(f.Data) == rootHost.Addr() {
		t.Error("the lock service still points at the dead root server")
	}
}

// A tablet that has already moved once keeps recovering correctly: the redo
// points accumulate one per log.
func TestTabletSurvivesSeveralServerDeaths(t *testing.T) {
	c := start(t, cluster.Options{Servers: 4})
	ctx := ctxFor(t, 90*time.Second)
	if err := c.CreateTable(ctx, "t", families, nil); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{}
	write := func(from, to int) {
		for i := from; i < to; i++ {
			row := rowName(i)
			if _, err := c.Client.Mutate(ctx, "t", row, setCell("anchor", "q", fmt.Sprint(i))); err != nil {
				t.Fatalf("write %d: %v", i, err)
			}
			want[row] = fmt.Sprint(i)
		}
	}
	check := func(when string) {
		missing := 0
		for row, v := range want {
			cs, err := c.Client.Read(ctx, "t", row, tablet.ReadOptions{})
			if err != nil || len(cs) != 1 || string(cs[0].Value) != v {
				missing++
			}
		}
		if missing != 0 {
			t.Errorf("%s: %d of %d rows missing", when, missing, len(want))
		}
	}
	write(0, 30)
	for death := 0; death < 2; death++ {
		var host *tabletserver.Server
		for _, s := range c.Servers {
			if s.Tablet("t", "") != nil {
				host = s
			}
		}
		// Only kill a server that is not carrying METADATA, to isolate this path.
		if host == nil || count(host, metadata.MetadataTable) > 0 {
			t.Skip("the user tablet shares a server with METADATA in this layout")
		}
		host.Crash()
		eventually(t, 20*time.Second, "reassignment", func() bool {
			for _, s := range c.Servers {
				if s != host && s.Tablet("t", "") != nil {
					return true
				}
			}
			return false
		})
		check(fmt.Sprintf("after death %d", death+1))
		write(30+death*30, 60+death*30)
	}
	check("at the end")
}

func newClient(c *cluster.Cluster) interface {
	Read(context.Context, string, string, tablet.ReadOptions) ([]cell.Cell, error)
	Close() error
} {
	return cluster.NewClient(c)
}

// ---- table lifecycle ----------------------------------------------------------------

func TestDeleteTable(t *testing.T) {
	c := start(t, cluster.Options{Servers: 2})
	ctx := ctxFor(t, 30*time.Second)
	c.CreateTable(ctx, "doomed", families, []string{"m"})
	for i := 0; i < 30; i++ {
		c.Client.Mutate(ctx, "doomed", rowName(i), setCell("anchor", "q", "v"))
	}
	mc, closeConn, _ := master.Connect(ctx, c.Lock)
	defer closeConn()
	if _, err := mc.DeleteTable(ctx, &pb.DeleteTableRequest{Table: "doomed"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mc.DeleteTable(ctx, &pb.DeleteTableRequest{Table: "doomed"}); status.Code(err) != codes.NotFound {
		t.Errorf("deleting twice: %v", err)
	}
	if _, err := c.Client.Read(ctx, "doomed", "a0000", tablet.ReadOptions{}); !errors.Is(err, metadata.ErrNoSuchTable) {
		t.Errorf("read of a deleted table: %v", err)
	}
	// It can be created again with different families, and starts empty.
	if err := c.CreateTable(ctx, "doomed", []cluster.FamilySpec{{Name: "other"}}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Client.Mutate(ctx, "doomed", "x", setCell("anchor", "q", "v")); err == nil {
		t.Error("the old schema survived the deletion")
	}
	if _, err := c.Client.Mutate(ctx, "doomed", "x", setCell("other", "q", "v")); err != nil {
		t.Errorf("the new schema: %v", err)
	}
	if cs, _ := c.Client.Read(ctx, "doomed", "a0000", tablet.ReadOptions{MaxVersions: tablet.AllVersions}); len(cs) != 0 {
		t.Errorf("data survived the deletion: %d cells", len(cs))
	}
}

func TestBalancerSpreadsTabletsOverNewServers(t *testing.T) {
	c := start(t, cluster.Options{Servers: 1})
	ctx := ctxFor(t, 60*time.Second)
	splits := []string{"b", "d", "f", "h", "j", "l", "n"}
	if err := c.CreateTable(ctx, "t", families, splits); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 60; i++ {
		c.Client.Mutate(ctx, "t", rowName(i), setCell("anchor", "q", fmt.Sprint(i)))
	}
	for i := 0; i < 2; i++ {
		if _, err := c.StartServer(ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
	m := c.ActiveMaster()
	eventually(t, 10*time.Second, "the master to see the new servers", func() bool { return len(m.LiveServers()) == 3 })
	for m.Balance(ctx) {
	}
	counts := map[string]int{}
	for _, a := range m.Assignments() {
		if a.Table == "t" {
			counts[a.Server]++
		}
	}
	lo, hi := 100, 0
	for _, s := range m.LiveServers() {
		lo, hi = min(lo, counts[s]), max(hi, counts[s])
	}
	if hi-lo > 1 {
		t.Errorf("tablets per server: %v", counts)
	}
	if m.Stats.Moves.Load() == 0 {
		t.Error("nothing moved")
	}
	for i := 0; i < 60; i++ {
		cs, err := c.Client.Read(ctx, "t", rowName(i), tablet.ReadOptions{})
		if err != nil || len(cs) != 1 {
			t.Fatalf("row %d after balancing: %v %v", i, cs, err)
		}
	}
}

// ---- splitting --------------------------------------------------------------------------

func splitCluster(t *testing.T) *cluster.Cluster {
	return start(t, cluster.Options{
		Servers: 3,
		Server: func(cfg *tabletserver.Config) {
			cfg.SplitBytes = 40 << 10
			cfg.MemtableBytes = 16 << 10
			cfg.SSTable = sstable.WriterOptions{BlockSize: 1024}
			cfg.SplitCheckInterval = 50 * time.Millisecond
		},
	})
}

func userTablets(m *master.Master, table string) int {
	n := 0
	for _, a := range m.Assignments() {
		if a.Table == table {
			n++
		}
	}
	return n
}

// Writers keep going while tablets split. Every acknowledged write must remain,
// every row must appear in a scan exactly once, and no two tablets may overlap.
func TestTabletsSplitUnderLoad(t *testing.T) {
	c := splitCluster(t)
	ctx := ctxFor(t, 120*time.Second)
	if err := c.CreateTable(ctx, "t", families, nil); err != nil {
		t.Fatal(err)
	}
	val := strings.Repeat("v", 1000)

	var mu sync.Mutex
	acked := map[string]bool{}
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 120; i++ {
				row := fmt.Sprintf("%c%02d-%04d", 'a'+rune((w*7+i)%26), w, i)
				if _, err := c.Client.Mutate(ctx, "t", row, setCell("anchor", "q", val)); err == nil {
					mu.Lock()
					acked[row] = true
					mu.Unlock()
				}
			}
		}(w)
	}
	wg.Wait()

	m := c.ActiveMaster()
	eventually(t, 30*time.Second, "tablets to split", func() bool {
		m.ScanNow()
		return userTablets(m, "t") >= 4
	})
	t.Logf("%d rows written, table now has %d tablets", len(acked), userTablets(m, "t"))
	if len(acked) < 400 {
		t.Fatalf("only %d writes acknowledged", len(acked))
	}

	// The master's view has no gaps or overlaps, and no tablet is unassigned.
	eventually(t, 20*time.Second, "a consistent view", func() bool {
		m.ScanNow()
		prevEnd := ""
		for _, a := range m.Assignments() {
			if a.Table != "t" {
				continue
			}
			if a.Start != prevEnd || a.Server == "" {
				return false
			}
			prevEnd = a.End
		}
		return prevEnd == ""
	})

	missing := 0
	for row := range acked {
		cs, err := c.Client.Read(ctx, "t", row, tablet.ReadOptions{})
		if err != nil || len(cs) != 1 {
			t.Logf("row %q: %d cells, err %v", row, len(cs), err)
			missing++
		}
	}
	if missing != 0 {
		t.Errorf("%d of %d acknowledged writes missing after the splits", missing, len(acked))
	}
	seen := map[string]int{}
	var last string
	ordered := true
	err := c.Client.Scan(ctx, "t", "", "", tablet.ReadOptions{}, 0, func(cl cell.Cell) bool {
		if cl.Key.Row < last {
			ordered = false
		}
		last = cl.Key.Row
		seen[cl.Key.Row]++
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	for row := range acked {
		if seen[row] != 1 {
			t.Fatalf("row %q appears %d times in a scan", row, seen[row])
		}
	}
	if !ordered {
		t.Error("scan out of order across the split tablets")
	}
}

// The children share the parent's SSTables until each rewrites its own; then the
// parent's files can be collected.
func TestSplitChildrenMaterializeAndGarbageIsCollected(t *testing.T) {
	c := start(t, cluster.Options{
		Servers: 2,
		Server: func(cfg *tabletserver.Config) {
			cfg.SplitBytes = 40 << 10
			cfg.MemtableBytes = 16 << 10
			cfg.SSTable = sstable.WriterOptions{BlockSize: 1024}
			cfg.SplitCheckInterval = 50 * time.Millisecond
		},
		Master: func(cfg *master.Config) { cfg.GCGrace = 150 * time.Millisecond },
	})
	ctx := ctxFor(t, 90*time.Second)
	c.CreateTable(ctx, "t", families, nil)
	val := strings.Repeat("v", 1000)
	for i := 0; i < 250; i++ {
		c.Client.Mutate(ctx, "t", rowName(i), setCell("anchor", "q", val))
	}
	m := c.ActiveMaster()
	eventually(t, 30*time.Second, "a split", func() bool { m.ScanNow(); return userTablets(m, "t") >= 2 })

	// Wait for the children to finish rewriting, then for the files to age.
	eventually(t, 30*time.Second, "children to own their SSTables", func() bool {
		for _, s := range c.Servers {
			for _, ti := range s.Tablets() {
				if ti.Table == "t" {
					if tb := s.Tablet("t", ti.Start); tb != nil && tb.HasInheritedSSTables() {
						return false
					}
				}
			}
		}
		return true
	})
	time.Sleep(300 * time.Millisecond)
	before := sstFiles(t, c, "tablets/t")
	n, err := m.CollectGarbage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	after := sstFiles(t, c, "tablets/t")
	if n == 0 || len(after) >= len(before) {
		t.Errorf("garbage collection removed %d files (%d before, %d after)", n, len(before), len(after))
	}
	for i := 0; i < 250; i++ {
		cs, err := c.Client.Read(ctx, "t", rowName(i), tablet.ReadOptions{})
		if err != nil || len(cs) != 1 {
			t.Fatalf("row %d after collecting garbage: %v %v", i, cs, err)
		}
	}
}

func sstFiles(t *testing.T, c *cluster.Cluster, root string) []string {
	var out []string
	tables, _ := c.FS.Dirs(root)
	_ = tables
	ends, _ := c.FS.Dirs(root)
	for _, e := range ends {
		files, _ := c.FS.List(root + "/" + e)
		for _, f := range files {
			if strings.HasSuffix(f, ".sst") {
				out = append(out, root+"/"+e+"/"+f)
			}
		}
	}
	return out
}

// ---- garbage collection ------------------------------------------------------------------

func TestGarbageCollectionRespectsTheGracePeriod(t *testing.T) {
	c := start(t, cluster.Options{
		Servers: 2,
		Master:  func(cfg *master.Config) { cfg.GCGrace = time.Hour },
	})
	ctx := ctxFor(t, 30*time.Second)
	c.CreateTable(ctx, "t", families, nil)
	for i := 0; i < 20; i++ {
		c.Client.Mutate(ctx, "t", rowName(i), setCell("anchor", "q", "v"))
	}
	m := c.ActiveMaster()
	// An SSTable and a half-written one that nothing references. They are fresh,
	// as a compaction's output is just before its manifest is saved.
	dir := filepath.Join(c.FS.(interface{ Root() string }).Root(), "tablets", "t", "min-max")
	os.MkdirAll(dir, 0o755)
	orphan := filepath.Join(dir, "99999999.sst")
	partial := filepath.Join(dir, "99999998.sst.tmp")
	os.WriteFile(orphan, []byte("an SSTable not yet recorded anywhere"), 0o644)
	os.WriteFile(partial, []byte("a writer that died"), 0o644)

	if n, err := m.CollectGarbage(ctx); err != nil || n != 0 {
		t.Errorf("collected %d files younger than the grace period (err %v)", n, err)
	}
	if _, err := os.Stat(orphan); err != nil {
		t.Error("a file younger than the grace period was deleted")
	}

	// The same files, once old enough, are collected.
	old := time.Now().Add(-2 * time.Hour)
	os.Chtimes(orphan, old, old)
	os.Chtimes(partial, old, old)
	if n, err := m.CollectGarbage(ctx); err != nil || n != 2 {
		t.Errorf("collected %d old unreferenced files, want 2 (err %v)", n, err)
	}
	if _, err := os.Stat(orphan); err == nil {
		t.Error("the old unreferenced SSTable survived")
	}
	// What is referenced is never deleted, however old.
	for _, s := range c.Servers {
		s.FlushTablets()
	}
	live := sstFiles(t, c, "tablets/t")
	for _, f := range live {
		os.Chtimes(filepath.Join(c.FS.(interface{ Root() string }).Root(), f), old, old)
	}
	m.CollectGarbage(ctx)
	for i := 0; i < 20; i++ {
		if cs, err := c.Client.Read(ctx, "t", rowName(i), tablet.ReadOptions{}); err != nil || len(cs) != 1 {
			t.Fatalf("row %d after collection: %v %v", i, cs, err)
		}
	}
	if len(sstFiles(t, c, "tablets/t")) != len(live) {
		t.Error("a referenced SSTable was collected")
	}
}

func TestMasterWithARaftLockService(t *testing.T) {
	c := start(t, cluster.Options{Servers: 3, Masters: 2, LockNodes: 3, LockOverGRPC: true})
	ctx := ctxFor(t, 60*time.Second)
	if err := c.CreateTable(ctx, "t", families, []string{"m"}); err != nil {
		t.Fatal(err)
	}
	var wrote atomic.Int64
	for i := 0; i < 40; i++ {
		if _, err := c.Client.Mutate(ctx, "t", rowName(i), setCell("anchor", "q", "v")); err == nil {
			wrote.Add(1)
		}
	}
	// The lock service loses its leader; masters and servers keep their sessions.
	rc := c.LockCluster()
	rc.Stop(rc.IndexOf(rc.Leader()))
	if _, err := rc.WaitLeader(15 * time.Second); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1500 * time.Millisecond) // longer than a session lease
	if c.ActiveMaster() == nil {
		t.Fatal("the master lost its session during the lock service election")
	}
	for _, s := range c.Servers {
		select {
		case <-s.Lost():
			t.Errorf("%s lost its session", s.ID())
		default:
		}
	}
	if err := c.CreateTable(ctx, "t2", families, nil); err != nil {
		t.Errorf("CreateTable after the election: %v", err)
	}
	if wrote.Load() != 40 {
		t.Errorf("only %d of 40 writes acknowledged", wrote.Load())
	}
}

// A client whose cache says one tablet covers a range that has since been split
// must not treat the first half's rows as the whole range. The server it asks
// serves only the left half now, and the scan must say so rather than quietly
// return fewer rows.
func TestScanThroughAStaleWideCacheEntryAfterASplit(t *testing.T) {
	c := start(t, cluster.Options{
		Servers: 2,
		Server: func(cfg *tabletserver.Config) {
			cfg.SSTable = sstable.WriterOptions{BlockSize: 512}
		},
	})
	ctx := ctxFor(t, 60*time.Second)
	if err := c.CreateTable(ctx, "t", families, nil); err != nil {
		t.Fatal(err)
	}
	val := strings.Repeat("v", 500)
	want := map[string]bool{}
	for i := 0; i < 100; i++ {
		row := fmt.Sprintf("r%04d", i)
		c.Client.Mutate(ctx, "t", row, setCell("anchor", "q", val))
		want[row] = true
	}
	count := func() map[string]int {
		seen := map[string]int{}
		if err := c.Client.Scan(ctx, "t", "", "", tablet.ReadOptions{}, 0, func(cl cell.Cell) bool {
			seen[cl.Key.Row]++
			return true
		}); err != nil {
			t.Fatal(err)
		}
		return seen
	}
	if got := count(); len(got) != 100 { // warms the cache with one wide entry
		t.Fatalf("scan before the split saw %d rows", len(got))
	}

	var host *tabletserver.Server
	for _, s := range c.Servers {
		if s.Tablet("t", "") != nil {
			host = s
		}
	}
	split, err := host.Split(ctx, "t", "")
	if err != nil || !split {
		t.Fatalf("Split = %v, %v", split, err)
	}

	seen := count() // the same client, with its stale cache
	for row := range want {
		if seen[row] != 1 {
			t.Fatalf("row %s appears %d times in a scan through a stale cache entry", row, seen[row])
		}
	}
}
