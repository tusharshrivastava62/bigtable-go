package cluster

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	"github.com/tusharshrivastava62/bigtable-go/internal/client"
	"github.com/tusharshrivastava62/bigtable-go/internal/lockservice"
	"github.com/tusharshrivastava62/bigtable-go/internal/metadata"
	pb "github.com/tusharshrivastava62/bigtable-go/internal/proto"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
	"github.com/tusharshrivastava62/bigtable-go/internal/tabletserver"
)

func bg() context.Context { return context.Background() }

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

func start(t *testing.T, opts Options) *Cluster {
	t.Helper()
	opts.Dir = t.TempDir()
	if opts.SessionTTL == 0 {
		opts.SessionTTL = 2 * time.Second
	}
	c, err := Start(ctxFor(t, 30*time.Second), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

var webFamilies = []FamilySpec{{Name: "anchor"}, {Name: "contents", MaxVersions: 3}}

func newWebtable(t *testing.T, c *Cluster, splits ...string) {
	t.Helper()
	if err := c.CreateTable(ctxFor(t, 30*time.Second), "webtable", webFamilies, splits); err != nil {
		t.Fatal(err)
	}
}

func set(row, fam, q, v string) []tablet.Mutation {
	return []tablet.Mutation{tablet.Set(fam, q, []byte(v))}
}

var all = tablet.ReadOptions{MaxVersions: tablet.AllVersions}

func dump(cs []cell.Cell) string {
	parts := make([]string, len(cs))
	for i, c := range cs {
		parts[i] = fmt.Sprintf("%s:%s=%s", c.Key.Family, c.Key.Qualifier, c.Value)
	}
	return strings.Join(parts, " ")
}

func rowName(i int) string { return fmt.Sprintf("%c%03d", 'a'+rune(i%26), i) }

// ---------------------------------------------------------------------------

func TestWriteReadAndScanAcrossTablets(t *testing.T) {
	c := start(t, Options{Servers: 3})
	newWebtable(t, c, "g", "p")
	ctx := ctxFor(t, 60*time.Second)

	want := map[string]string{}
	for i := 0; i < 150; i++ {
		row := rowName(i)
		v := fmt.Sprintf("page-%d", i)
		if _, err := c.Client.Mutate(ctx, "webtable", row, set(row, "contents", "", v)); err != nil {
			t.Fatalf("Mutate %s: %v", row, err)
		}
		want[row] = v
	}
	for row, v := range want {
		cs, err := c.Client.Read(ctx, "webtable", row, tablet.ReadOptions{})
		if err != nil || len(cs) != 1 || string(cs[0].Value) != v {
			t.Fatalf("Read %s = %v, %v; want %s", row, cs, err, v)
		}
	}

	var keys []string
	for k := range want {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var scanned []string
	err := c.Client.Scan(ctx, "webtable", "", "", tablet.ReadOptions{}, 0, func(cl cell.Cell) bool {
		scanned = append(scanned, cl.Key.Row)
		return true
	})
	if err != nil || fmt.Sprint(scanned) != fmt.Sprint(keys) {
		t.Fatalf("full scan: err=%v, %d rows, want %d in order", err, len(scanned), len(keys))
	}

	// A range that starts and ends inside different tablets.
	scanned = nil
	c.Client.Scan(ctx, "webtable", "e000", "r000", tablet.ReadOptions{}, 0, func(cl cell.Cell) bool {
		scanned = append(scanned, cl.Key.Row)
		return true
	})
	var wantRange []string
	for _, k := range keys {
		if k >= "e000" && k < "r000" {
			wantRange = append(wantRange, k)
		}
	}
	if fmt.Sprint(scanned) != fmt.Sprint(wantRange) || len(wantRange) < 40 {
		t.Errorf("range scan: %d rows, want %d", len(scanned), len(wantRange))
	}

	// A row limit that spans a tablet boundary, and an early stop.
	scanned = nil
	c.Client.Scan(ctx, "webtable", "", "", tablet.ReadOptions{}, 40, func(cl cell.Cell) bool {
		scanned = append(scanned, cl.Key.Row)
		return true
	})
	if fmt.Sprint(scanned) != fmt.Sprint(keys[:40]) {
		t.Errorf("row limit: got %d rows", len(scanned))
	}
	n := 0
	c.Client.Scan(ctx, "webtable", "", "", tablet.ReadOptions{}, 0, func(cell.Cell) bool { n++; return n < 5 })
	if n != 5 {
		t.Errorf("early stop saw %d cells", n)
	}

	// The master spread the tablets, METADATA's included, over every server.
	for _, s := range c.Servers {
		if len(s.Tablets()) == 0 {
			t.Errorf("%s holds no tablets", s.ID())
		}
	}
}

func TestVersionsDeletesAndCountersThroughClient(t *testing.T) {
	c := start(t, Options{})
	newWebtable(t, c)
	ctx := ctxFor(t, 30*time.Second)
	cl := c.Client

	for i := 1; i <= 5; i++ {
		cl.Mutate(ctx, "webtable", "r", []tablet.Mutation{tablet.SetAt("contents", "", int64(i), []byte(fmt.Sprintf("v%d", i)))})
	}
	got, _ := cl.Read(ctx, "webtable", "r", all)
	if len(got) != 3 || string(got[0].Value) != "v5" { // the family keeps three versions
		t.Errorf("contents versions: %s", dump(got))
	}
	cl.Mutate(ctx, "webtable", "r", []tablet.Mutation{tablet.SetAt("anchor", "cnnsi.com", 9, []byte("CNN"))})
	cl.Mutate(ctx, "webtable", "r", []tablet.Mutation{tablet.DeleteColumnAt("anchor", "cnnsi.com", 9)})
	if got, _ := cl.Read(ctx, "webtable", "r", tablet.ReadOptions{Columns: []tablet.ColumnFilter{{Family: "anchor", AnyQualifier: true}}}); len(got) != 0 {
		t.Errorf("deleted column still visible: %s", dump(got))
	}
	// The empty qualifier is a real column: contents: .
	if got, _ := cl.Read(ctx, "webtable", "r", tablet.ReadOptions{Columns: []tablet.ColumnFilter{{Family: "contents", Qualifier: ""}}}); len(got) != 1 {
		t.Errorf("exact empty-qualifier column: %s", dump(got))
	}
	for i := 0; i < 5; i++ {
		if _, err := cl.Mutate(ctx, "webtable", "hits", []tablet.Mutation{tablet.Increment("anchor", "n", 2)}); err != nil {
			t.Fatal(err)
		}
	}
	cs, _ := cl.Read(ctx, "webtable", "hits", tablet.ReadOptions{})
	if v, _ := tablet.DecodeCounter(cs[0].Value); v != 10 {
		t.Errorf("counter = %d", v)
	}
}

func TestErrorsReachTheClient(t *testing.T) {
	c := start(t, Options{})
	newWebtable(t, c)
	ctx := ctxFor(t, 30*time.Second)
	if _, err := c.Client.Mutate(ctx, "webtable", "r", []tablet.Mutation{tablet.Set("nosuchfamily", "q", []byte("x"))}); !errors.Is(err, tablet.ErrUnknownFamily) {
		t.Errorf("unknown family: %v", err)
	}
	c.Client.Mutate(ctx, "webtable", "r", set("r", "anchor", "name", "text"))
	if _, err := c.Client.Mutate(ctx, "webtable", "r", []tablet.Mutation{tablet.Increment("anchor", "name", 1)}); !errors.Is(err, tablet.ErrNotCounter) {
		t.Errorf("increment of text: %v", err)
	}
	if _, err := c.Client.Read(ctx, "nosuchtable", "r", all); !errors.Is(err, metadata.ErrNoSuchTable) {
		t.Errorf("unknown table: %v", err)
	}
	if _, err := c.Client.Mutate(ctx, "webtable", "r", nil); !errors.Is(err, tablet.ErrEmptyMutation) {
		t.Errorf("empty mutation: %v", err)
	}
}

// A cold lookup walks lock service, root tablet, METADATA tablet; after that the
// client talks to the tablet server directly.
func TestLocationHierarchyAndCache(t *testing.T) {
	c := start(t, Options{})
	newWebtable(t, c, "m")
	ctx := ctxFor(t, 30*time.Second)
	cl := client.New(c.Lock, client.Options{}) // cold cache
	defer cl.Close()
	loc := cl.Locator()

	if _, err := cl.Read(ctx, "webtable", "a", all); err != nil {
		t.Fatal(err)
	}
	st := &loc.Stats
	if st.LockReads.Load() != 1 || st.RootReads.Load() != 1 || st.MetaReads.Load() != 1 {
		t.Errorf("cold lookup: lock=%d root=%d metadata=%d, want one each",
			st.LockReads.Load(), st.RootReads.Load(), st.MetaReads.Load())
	}
	cl.Read(ctx, "webtable", "b", all) // same tablet
	cl.Read(ctx, "webtable", "c", all)
	if st.LockReads.Load() != 1 || st.RootReads.Load() != 1 || st.MetaReads.Load() != 1 {
		t.Errorf("warm lookups touched the hierarchy: lock=%d root=%d metadata=%d",
			st.LockReads.Load(), st.RootReads.Load(), st.MetaReads.Load())
	}
	// The other tablet was prefetched by the same METADATA read.
	cl.Read(ctx, "webtable", "z", all)
	if st.MetaReads.Load() != 1 {
		t.Errorf("METADATA read again for a neighbouring tablet (%d reads)", st.MetaReads.Load())
	}
}

func TestClientRecoversWhenATabletMoves(t *testing.T) {
	c := start(t, Options{Servers: 3})
	newWebtable(t, c, "m")
	ctx := ctxFor(t, 60*time.Second)
	cl := c.Client
	for i := 0; i < 30; i++ {
		cl.Mutate(ctx, "webtable", fmt.Sprintf("a%02d", i), set("", "anchor", "q", fmt.Sprint(i)))
	}
	before := cl.Locator().Stats.Invalidated.Load()

	// Move the tablet [“”, "m") to a server that does not hold it.
	var from, to *tabletserver.Server
	for _, s := range c.Servers {
		for _, ti := range s.Tablets() {
			if ti.Table == "webtable" && ti.Start == "" {
				from = s
			}
		}
	}
	for _, s := range c.Servers {
		if s != from {
			to = s
			break
		}
	}
	if err := c.MoveTablet(ctx, "webtable", "", "m", to); err != nil {
		t.Fatal(err)
	}

	// The client's cache still points at the old server.
	for i := 0; i < 30; i++ {
		cs, err := cl.Read(ctx, "webtable", fmt.Sprintf("a%02d", i), tablet.ReadOptions{})
		if err != nil || len(cs) != 1 || string(cs[0].Value) != fmt.Sprint(i) {
			t.Fatalf("Read after the move: %v, %v", cs, err)
		}
	}
	if cl.Locator().Stats.Invalidated.Load() == before {
		t.Error("the client never noticed its cache was stale")
	}
	// A write goes to the new home as well.
	if _, err := cl.Mutate(ctx, "webtable", "a00", set("", "anchor", "q", "after")); err != nil {
		t.Fatal(err)
	}
	if to.Tablet("webtable", "a00") == nil {
		t.Error("the tablet is not on the new server")
	}
}

func TestClientRecoversWhenAMetadataTabletMoves(t *testing.T) {
	c := start(t, Options{Servers: 3})
	newWebtable(t, c, "m")
	ctx := ctxFor(t, 60*time.Second)
	cl := c.Client
	cl.Mutate(ctx, "webtable", "a", set("", "anchor", "q", "1")) // warms the METADATA tablet's location

	var from, to *tabletserver.Server
	for _, s := range c.Servers {
		for _, ti := range s.Tablets() {
			if ti.Table == metadata.MetadataTable && ti.Start == metadata.RootTabletEnd {
				from = s
			}
		}
	}
	for _, s := range c.Servers {
		if s != from {
			to = s
			break
		}
	}
	if err := c.MoveTablet(ctx, metadata.MetadataTable, metadata.RootTabletEnd, "", to); err != nil {
		t.Fatal(err)
	}
	// A row in a tablet the client has not looked up yet needs METADATA again.
	if _, err := cl.Mutate(ctx, "webtable", "z", set("", "anchor", "q", "2")); err != nil {
		t.Fatalf("lookup through a moved METADATA tablet: %v", err)
	}
	if cs, err := cl.Read(ctx, "webtable", "z", tablet.ReadOptions{}); err != nil || len(cs) != 1 {
		t.Errorf("Read: %v %v", cs, err)
	}
}

func TestClientRecoversWhenTheRootTabletMoves(t *testing.T) {
	c := start(t, Options{Servers: 3})
	newWebtable(t, c, "m")
	ctx := ctxFor(t, 60*time.Second)
	cl := c.Client
	cl.Mutate(ctx, "webtable", "a", set("", "anchor", "q", "1"))

	var from, to *tabletserver.Server
	for _, s := range c.Servers {
		for _, ti := range s.Tablets() {
			if ti.Table == metadata.MetadataTable && ti.Start == "" {
				from = s
			}
		}
	}
	for _, s := range c.Servers {
		if s != from {
			to = s
			break
		}
	}
	if err := c.MoveTablet(ctx, metadata.MetadataTable, "", metadata.RootTabletEnd, to); err != nil {
		t.Fatal(err)
	}
	if f, _ := c.Lock.Get(ctx, metadata.RootPath); string(f.Data) != to.Addr() {
		t.Fatalf("the lock service still names the old root: %s", f.Data)
	}
	// Both an existing client and a new one find their way.
	if _, err := cl.Mutate(ctx, "webtable", "z", set("", "anchor", "q", "2")); err != nil {
		t.Fatalf("warm client: %v", err)
	}
	fresh := client.New(c.Lock, client.Options{})
	defer fresh.Close()
	if cs, err := fresh.Read(ctx, "webtable", "a", tablet.ReadOptions{}); err != nil || len(cs) != 1 {
		t.Errorf("fresh client: %v %v", cs, err)
	}
}

// ---- registration and leases ---------------------------------------------------------

func TestServersRegisterInTheLockService(t *testing.T) {
	c := start(t, Options{Servers: 3})
	ctx := ctxFor(t, 10*time.Second)
	names, err := c.Lock.List(ctx, metadata.ServersDir)
	if err != nil || len(names) != 3 {
		t.Fatalf("servers directory = %v, %v", names, err)
	}
	probe, _ := c.Lock.OpenSession(ctx, time.Hour)
	for _, s := range c.Servers {
		f, err := c.Lock.Get(ctx, metadata.ServersDir+"/"+s.ID())
		if err != nil || f.Owner == 0 {
			t.Fatalf("%s: %+v %v", s.ID(), f, err)
		}
		var info pb.ServerInfo
		if err := proto.Unmarshal(f.Data, &info); err != nil || info.Address != s.Addr() || info.LogDir != s.LogDir() {
			t.Errorf("%s registered %+v", s.ID(), &info)
		}
		// The server holds an exclusive lock on its file: no one else can.
		r, _ := c.Lock.TryLock(ctx, metadata.ServersDir+"/"+s.ID(), probe)
		if r.Acquired || r.Holder != f.Owner {
			t.Errorf("%s lock: %+v (file owner %d)", s.ID(), r, f.Owner)
		}
	}
}

func TestStopUnregistersAtOnceAndCrashAfterTheLease(t *testing.T) {
	c := start(t, Options{Servers: 3, SessionTTL: 500 * time.Millisecond})
	ctx := ctxFor(t, 20*time.Second)
	graceful, crashed := c.Servers[1], c.Servers[2]
	path := func(s *tabletserver.Server) string { return metadata.ServersDir + "/" + s.ID() }

	if err := graceful.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Lock.Get(ctx, path(graceful)); !errors.Is(err, lockservice.ErrNotFound) {
		t.Errorf("a stopped server is still registered: %v", err)
	}

	crashed.Crash()
	if _, err := c.Lock.Get(ctx, path(crashed)); err != nil {
		t.Fatalf("a crashed server unregistered at once: %v (its lease has not run out)", err)
	}
	eventually(t, 5*time.Second, "the crashed server's registration to expire", func() bool {
		_, err := c.Lock.Get(ctx, path(crashed))
		return errors.Is(err, lockservice.ErrNotFound)
	})
}

func TestServerStopsServingWhenItsLeaseIsLost(t *testing.T) {
	c := start(t, Options{Servers: 3, SessionTTL: 600 * time.Millisecond, NoMaster: true})
	newWebtable(t, c)
	ctx := ctxFor(t, 30*time.Second)
	if _, err := c.Client.Mutate(ctx, "webtable", "r", set("", "anchor", "q", "1")); err != nil {
		t.Fatal(err)
	}
	var host *tabletserver.Server
	for _, s := range c.Servers {
		if s.Tablet("webtable", "r") != nil {
			host = s
		}
	}
	// Someone ends the host's session, as the lock service would after missed
	// renewals.
	f, _ := c.Lock.Get(ctx, metadata.ServersDir+"/"+host.ID())
	if err := c.Lock.CloseSession(ctx, f.Owner); err != nil {
		t.Fatal(err)
	}
	select {
	case <-host.Lost():
	case <-time.After(5 * time.Second):
		t.Fatal("the server did not notice it had lost its lease")
	}
	if len(host.Tablets()) != 0 {
		t.Errorf("a server that lost its lease still holds tablets: %v", host.Tablets())
	}
	short := ctxFor(t, 1500*time.Millisecond)
	if _, err := c.Client.Read(short, "webtable", "r", all); err == nil {
		t.Error("a server without a lease answered a read")
	}
}

// ---- crash and restart --------------------------------------------------------------

func hostOf(c *Cluster, table, row string) *tabletserver.Server {
	for _, s := range c.Servers {
		if s.Tablet(table, row) != nil {
			return s
		}
	}
	return nil
}

func TestRestartedServerReplaysItsCommitLog(t *testing.T) {
	c := start(t, Options{Servers: 3, SessionTTL: 500 * time.Millisecond, NoMaster: true})
	newWebtable(t, c)
	ctx := ctxFor(t, 60*time.Second)
	for i := 0; i < 40; i++ {
		if _, err := c.Client.Mutate(ctx, "webtable", rowName(i), set("", "anchor", "q", fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	host := hostOf(c, "webtable", "a000")
	id := host.ID()
	host.Tablet("webtable", "a000").MinorCompaction() // half the data is flushed, half only in the log
	for i := 40; i < 80; i++ {
		c.Client.Mutate(ctx, "webtable", rowName(i), set("", "anchor", "q", fmt.Sprint(i)))
	}
	host.Crash()

	// A new instance under the same ID, once the old registration has expired.
	var reborn *tabletserver.Server
	eventually(t, 10*time.Second, "the replacement to register", func() bool {
		s, err := c.StartServer(ctx, func(cfg *tabletserver.Config) { cfg.ID = id })
		if err == nil {
			reborn = s
		}
		return err == nil
	})
	d := metadata.Descriptor{Table: "webtable", Start: "", End: ""}
	got, err := readDescriptor(ctx, c, d)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Assign(ctx, reborn.Addr(), got); err != nil {
		t.Fatal(err)
	}
	if err := c.SetLocation(ctx, got, reborn.Addr()); err != nil {
		t.Fatal(err)
	}
	replayed := reborn.Tablet("webtable", "a000").Stats.ReplayedRecords.Load()
	if replayed != 40 {
		t.Errorf("replayed %d records; the 40 unflushed writes should come back from the log, the flushed 40 from SSTables", replayed)
	}
	for i := 0; i < 80; i++ {
		cs, err := c.Client.Read(ctx, "webtable", rowName(i), tablet.ReadOptions{})
		if err != nil || len(cs) != 1 || string(cs[0].Value) != fmt.Sprint(i) {
			t.Fatalf("row %d after the crash: %v, %v", i, cs, err)
		}
	}
}

func readDescriptor(ctx context.Context, c *Cluster, d metadata.Descriptor) (metadata.Descriptor, error) {
	cells, err := c.Client.Read(ctx, metadata.MetadataTable, d.Key(), tablet.ReadOptions{})
	if err != nil {
		return d, err
	}
	row := metadata.Row{Key: d.Key(), Columns: map[string][]byte{}}
	for _, cl := range cells {
		row.Columns[metadata.Column(cl.Key.Family, cl.Key.Qualifier)] = cl.Value
	}
	return metadata.ParseRow(row)
}

func TestGracefulStopLeavesNothingToReplay(t *testing.T) {
	c := start(t, Options{Servers: 3, NoMaster: true})
	newWebtable(t, c)
	ctx := ctxFor(t, 60*time.Second)
	for i := 0; i < 30; i++ {
		c.Client.Mutate(ctx, "webtable", rowName(i), set("", "anchor", "q", fmt.Sprint(i)))
	}
	host := hostOf(c, "webtable", "a000")
	if err := host.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	fresh, err := c.StartServer(ctx, nil) // a different server, a different log
	if err != nil {
		t.Fatal(err)
	}
	d, err := readDescriptor(ctx, c, metadata.Descriptor{Table: "webtable"})
	if err != nil {
		t.Fatal(err)
	}
	if len(d.SSTables) == 0 {
		t.Fatal("the stopped server left no SSTables in METADATA")
	}
	if err := c.Assign(ctx, fresh.Addr(), d); err != nil {
		t.Fatal(err)
	}
	c.SetLocation(ctx, d, fresh.Addr())
	if n := fresh.Tablet("webtable", "a000").Stats.ReplayedRecords.Load(); n != 0 {
		t.Errorf("replayed %d records on a tablet that was cleanly handed over", n)
	}
	for i := 0; i < 30; i++ {
		if cs, err := c.Client.Read(ctx, "webtable", rowName(i), tablet.ReadOptions{}); err != nil || len(cs) != 1 {
			t.Fatalf("row %d: %v %v", i, cs, err)
		}
	}
}

func TestShutdownFlushesEveryTablet(t *testing.T) {
	opts := Options{Dir: t.TempDir(), Servers: 3, SessionTTL: 2 * time.Second}
	c, err := Start(ctxFor(t, 30*time.Second), opts)
	if err != nil {
		t.Fatal(err)
	}
	newWebtable(t, c, "h", "p")
	for i := 0; i < 60; i++ {
		c.Client.Mutate(ctxFor(t, 30*time.Second), "webtable", rowName(i), set("", "anchor", "q", fmt.Sprint(i)))
	}
	begin := time.Now()
	c.Shutdown(ctxFor(t, 30*time.Second))
	if took := time.Since(begin); took > 3*time.Second {
		t.Errorf("a clean shutdown took %v; METADATA should stay reachable until the last server", took)
	}
	// Every tablet was flushed: each has SSTables on disk.
	found := 0
	for _, dir := range []string{"min-68", "68-70", "70-max"} {
		names, _ := c.FS.List("tablets/webtable/" + dir)
		for _, n := range names {
			if strings.HasSuffix(n, ".sst") {
				found++
				break
			}
		}
	}
	if found != 3 {
		t.Errorf("only %d of 3 webtable tablets have SSTables after a clean shutdown", found)
	}
}

// One server holds the METADATA tablets and the ordinary tablet whose manifest
// is recorded in them. Stopping it cleanly must still flush that tablet.
func TestStopFlushesATabletWhoseMetadataIsOnTheSameServer(t *testing.T) {
	c := start(t, Options{Servers: 1})
	newWebtable(t, c)
	ctx := ctxFor(t, 30*time.Second)
	for i := 0; i < 20; i++ {
		c.Client.Mutate(ctx, "webtable", rowName(i), set("", "anchor", "q", fmt.Sprint(i)))
	}
	begin := time.Now()
	if err := c.Servers[0].Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(begin); took > 3*time.Second {
		t.Errorf("Stop took %v", took)
	}
	names, _ := c.FS.List("tablets/webtable/min-max")
	flushed := false
	for _, n := range names {
		flushed = flushed || strings.HasSuffix(n, ".sst")
	}
	if !flushed {
		t.Errorf("the tablet was not flushed: %v", names)
	}
}

// Without request IDs a mutation that cannot safely be repeated is not retried
// when its outcome is unknown. With them (the default) every mutation is safe to
// retry, so the client keeps trying.
func TestRetryPolicyWithAndWithoutRequestIDs(t *testing.T) {
	c := start(t, Options{Servers: 3, SessionTTL: 500 * time.Millisecond, NoMaster: true})
	newWebtable(t, c)
	ctx := ctxFor(t, 30*time.Second)
	c.Client.Mutate(ctx, "webtable", "r", set("", "anchor", "q", "x"))
	hostOf(c, "webtable", "r").Crash()

	legacy := client.New(c.Lock, client.Options{NoDedup: true})
	defer legacy.Close()
	begin := time.Now()
	_, err := legacy.Mutate(ctxFor(t, 5*time.Second), "webtable", "r", []tablet.Mutation{tablet.Increment("anchor", "n", 1)})
	if !errors.Is(err, client.ErrMaybeApplied) {
		t.Errorf("an increment without an ID against a dead server: %v, want ErrMaybeApplied", err)
	}
	if time.Since(begin) > 3*time.Second {
		t.Errorf("the increment kept retrying for %v", time.Since(begin))
	}

	// With an ID the client retries until it gives up, and never reports the
	// outcome as unknown.
	_, err = c.Client.Mutate(ctxFor(t, 3*time.Second), "webtable", "r", []tablet.Mutation{tablet.Increment("anchor", "n", 1)})
	if err == nil || errors.Is(err, client.ErrMaybeApplied) {
		t.Errorf("an increment with an ID against a dead server: %v", err)
	}
}

// ---- lock service variants ------------------------------------------------------------

func TestOverGRPCWithARaftLockService(t *testing.T) {
	c := start(t, Options{Servers: 3, LockNodes: 3, LockOverGRPC: true})
	newWebtable(t, c, "m")
	ctx := ctxFor(t, 60*time.Second)
	for i := 0; i < 40; i++ {
		if _, err := c.Client.Mutate(ctx, "webtable", rowName(i), set("", "anchor", "q", fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	// Losing the lock service leader must not stop reads and writes on tablets
	// the client already knows, and must not stop the system finding new ones.
	rc := c.LockCluster()
	leader := rc.Leader()
	rc.Stop(rc.IndexOf(leader))
	if _, err := rc.WaitLeader(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	for i := 40; i < 60; i++ {
		if _, err := c.Client.Mutate(ctx, "webtable", rowName(i), set("", "anchor", "q", fmt.Sprint(i))); err != nil {
			t.Fatalf("write %d after the lock service lost its leader: %v", i, err)
		}
	}
	fresh := client.New(c.Lock, client.Options{})
	defer fresh.Close()
	for i := 0; i < 60; i += 7 {
		if cs, err := fresh.Read(ctx, "webtable", rowName(i), tablet.ReadOptions{}); err != nil || len(cs) != 1 {
			t.Fatalf("fresh client, row %d: %v %v", i, cs, err)
		}
	}
	// The servers' sessions survived the election.
	for _, s := range c.Servers {
		select {
		case <-s.Lost():
			t.Errorf("%s lost its session during the election", s.ID())
		default:
		}
	}
}

// ---- the whole stack under churn ---------------------------------------------------------

// Writers keep going while tablets are moved between servers over and over.
// Every acknowledged write must still be there afterwards.
func TestAcknowledgedWritesSurviveTabletMigrations(t *testing.T) {
	c := start(t, Options{Servers: 3})
	newWebtable(t, c, "h", "p")
	ctx := ctxFor(t, 120*time.Second)

	var mu sync.Mutex
	acked := map[string]string{}
	var failures atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				row := fmt.Sprintf("%c-%d-%04d", 'a'+rune((w*5+i)%26), w, i)
				val := fmt.Sprintf("w%d-%d", w, i)
				_, err := c.Client.Mutate(ctx, "webtable", row, set("", "anchor", "q", val))
				if err != nil {
					failures.Add(1)
					continue
				}
				mu.Lock()
				acked[row] = val
				mu.Unlock()
			}
		}(w)
	}

	tabletRanges := [][2]string{{"", "h"}, {"h", "p"}, {"p", ""}}
	for round := 0; round < 9; round++ {
		time.Sleep(60 * time.Millisecond)
		r := tabletRanges[round%3]
		var from *tabletserver.Server
		for _, s := range c.Servers {
			for _, ti := range s.Tablets() {
				if ti.Table == "webtable" && ti.Start == r[0] {
					from = s
				}
			}
		}
		to := c.Servers[(indexOf(c, from)+1)%len(c.Servers)]
		if err := c.MoveTablet(ctx, "webtable", r[0], r[1], to); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
	}
	close(stop)
	wg.Wait()

	if len(acked) < 100 {
		t.Fatalf("only %d writes were acknowledged", len(acked))
	}
	t.Logf("%d acknowledged writes, %d failed attempts, across 9 tablet moves", len(acked), failures.Load())
	missing := 0
	for row, val := range acked {
		cs, err := c.Client.Read(ctx, "webtable", row, tablet.ReadOptions{})
		if err != nil || len(cs) != 1 || string(cs[0].Value) != val {
			missing++
		}
	}
	if missing != 0 {
		t.Errorf("%d of %d acknowledged writes missing after the migrations", missing, len(acked))
	}
}

func indexOf(c *Cluster, s *tabletserver.Server) int {
	for i, x := range c.Servers {
		if x == s {
			return i
		}
	}
	return 0
}
