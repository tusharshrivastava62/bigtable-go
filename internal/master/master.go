// Package master implements the Bigtable master (Section 5.2). The master
// assigns tablets to tablet servers, detects when servers join or die, balances
// load, creates and deletes tables, and garbage collects SSTables (Section 6).
// It is not on the path of client reads and writes, so it is lightly loaded.
//
// At most one master is active at a time: it holds an exclusive lock in the lock
// service (Section 4), and the others wait for it. A master that loses its
// session stops acting, and every assignment it sends carries the lock's fencing
// token, which a tablet server checks, so a master that was paused and has been
// replaced cannot disturb the new one.
//
// The master keeps no durable state of its own. When one takes over it rebuilds
// its view from three sources: the servers directory in the lock service (which
// servers are alive), each live server (what it is serving), and METADATA (what
// tablets exist). This is the startup protocol of Section 5.2.
package master

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	"github.com/tusharshrivastava62/bigtable-go/internal/client"
	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
	"github.com/tusharshrivastava62/bigtable-go/internal/lockservice"
	"github.com/tusharshrivastava62/bigtable-go/internal/metadata"
	pb "github.com/tusharshrivastava62/bigtable-go/internal/proto"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
)

// ErrNotActive is returned by a master that is not (or is no longer) the active
// one.
var ErrNotActive = errors.New("master: not the active master")

// Config configures a master.
type Config struct {
	// ID names the master in logs. Default "master-<port>".
	ID         string
	ListenAddr string // default 127.0.0.1:0
	FS         gfs.FS
	Lock       lockservice.Store
	// SessionTTL is the lock service lease. Default 3s.
	SessionTTL time.Duration
	// ReconcileInterval is how often the master checks which servers are alive
	// and what they serve. Default 250ms.
	ReconcileInterval time.Duration
	// ScanInterval is how often it rereads METADATA to find tablets it does not
	// know of, such as new halves of a split. Default 1s.
	ScanInterval time.Duration
	// BalanceInterval, if non-zero, moves a tablet from the most to the least
	// loaded server at that interval when they differ by more than one.
	BalanceInterval time.Duration
	// GCInterval, if non-zero, runs SSTable garbage collection at that interval.
	GCInterval time.Duration
	// MissingLimit is how many consecutive checks a live server may fail to report
	// a tablet that it was given before the master treats the tablet as lost and
	// assigns it again. A server is trusted to hold what it was assigned: during a
	// split or a move it is briefly not serving a tablet, and reassigning then
	// would put the tablet on two servers. Default 20.
	MissingLimit int
	// GCGrace is how old an unreferenced file must be before it is deleted. It
	// must exceed the time a compaction takes between writing an SSTable and
	// recording it. Default 1 minute.
	GCGrace time.Duration
}

// Stats counts what the master has done.
type Stats struct {
	Assigns         atomic.Int64 // tablet loads requested
	Reassigns       atomic.Int64 // loads of a tablet that had a server before
	ServersLost     atomic.Int64
	Moves           atomic.Int64
	GCRuns          atomic.Int64
	GCDeleted       atomic.Int64
	SplitsReported  atomic.Int64
	TabletsCreated  atomic.Int64
	TabletsAssigned atomic.Int64
	// LogsSorted counts dead servers' logs the master had sorted.
	LogsSorted         atomic.Int64
	LogSegmentsTrimmed atomic.Int64
	LogsRemoved        atomic.Int64
}

type tabletKey struct{ table, end string }

type tabletState struct {
	desc   metadata.Descriptor // Start is the implied start
	server string              // ID of the server serving it; empty if unassigned
	// missing counts consecutive checks in which the server did not report the
	// tablet.
	missing int
}

func (t *tabletState) key() tabletKey { return tabletKey{t.desc.Table, t.desc.End} }

type serverState struct {
	id      string
	addr    string
	logDir  string
	session uint64
}

// Master is a master process.
type Master struct {
	cfg   Config
	id    string
	addr  string
	Stats Stats

	lis    net.Listener
	grpc   *grpc.Server
	sess   *lockservice.Session
	client *client.Client

	active   atomic.Bool
	token    atomic.Uint64
	activeCh chan struct{}
	activate sync.Once
	stop     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
	scanNow  chan struct{}

	connMu sync.Mutex
	conns  map[string]*grpc.ClientConn

	// opMu serializes everything that changes the master's view or the cluster.
	opMu    sync.Mutex
	servers map[string]*serverState
	tablets map[tabletKey]*tabletState
	// deadAt records when the master noticed each server was gone; maxSeqs caches
	// the length of dead servers' logs, which no longer change.
	deadAt  map[string]time.Time
	maxSeqs map[string]uint64

	recMu    sync.Mutex
	recovery []RecoveryEvent
}

// New creates a master. Call Start to run it.
func New(cfg Config) (*Master, error) {
	if cfg.FS == nil || cfg.Lock == nil {
		return nil, errors.New("master: FS and Lock are required")
	}
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = "127.0.0.1:0"
	}
	if cfg.SessionTTL <= 0 {
		cfg.SessionTTL = 3 * time.Second
	}
	if cfg.ReconcileInterval <= 0 {
		cfg.ReconcileInterval = 250 * time.Millisecond
	}
	if cfg.ScanInterval <= 0 {
		cfg.ScanInterval = time.Second
	}
	if cfg.GCGrace <= 0 {
		cfg.GCGrace = time.Minute
	}
	if cfg.MissingLimit <= 0 {
		cfg.MissingLimit = 20
	}
	return &Master{
		cfg: cfg, activeCh: make(chan struct{}), stop: make(chan struct{}), scanNow: make(chan struct{}, 1),
		conns: map[string]*grpc.ClientConn{}, servers: map[string]*serverState{}, tablets: map[tabletKey]*tabletState{},
		deadAt: map[string]time.Time{}, maxSeqs: map[string]uint64{},
	}, nil
}

// Addr returns the address the master's gRPC service listens on.
func (m *Master) Addr() string { return m.addr }

// ID returns the master's name.
func (m *Master) ID() string { return m.id }

// Active reports whether this master currently holds the master lock and has
// finished starting up.
func (m *Master) Active() bool { return m.active.Load() && m.sess != nil && m.sess.Valid() }

// Lost is closed if the master's lock service session expires. The master has
// then stopped for good: like the paper's, it does not try to rejoin, and a
// cluster manager is expected to start another.
func (m *Master) Lost() <-chan struct{} { return m.sess.Expired() }

// WaitActive blocks until the master has become active.
func (m *Master) WaitActive(ctx context.Context) error {
	select {
	case <-m.activeCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Token returns the fencing token of the master lock, valid while Active.
func (m *Master) Token() uint64 { return m.token.Load() }

// Start begins running the master. It returns immediately; the master serves
// once it has acquired the master lock and completed its startup protocol.
func (m *Master) Start(ctx context.Context) error {
	lis, err := net.Listen("tcp", m.cfg.ListenAddr)
	if err != nil {
		return err
	}
	m.lis = lis
	m.addr = lis.Addr().String()
	m.id = m.cfg.ID
	if m.id == "" {
		_, port, _ := net.SplitHostPort(m.addr)
		m.id = "master-" + port
	}
	m.client = client.New(m.cfg.Lock, client.Options{})
	if m.sess, err = lockservice.OpenSession(ctx, m.cfg.Lock, m.cfg.SessionTTL, nil); err != nil {
		lis.Close()
		return err
	}
	m.grpc = grpc.NewServer()
	pb.RegisterMasterServer(m.grpc, &rpc{m: m})
	m.wg.Add(2)
	go func() { defer m.wg.Done(); m.grpc.Serve(lis) }()
	go m.run()
	return nil
}

// Stop shuts the master down cleanly, releasing the lock at once so a standby
// can take over.
func (m *Master) Stop(ctx context.Context) error {
	m.shutdown()
	err := m.sess.Close(ctx)
	m.wg.Wait()
	m.release()
	return err
}

// Crash stops the master the way a killed process stops: the session is left to
// expire and the lock is held until it does.
func (m *Master) Crash() {
	m.sess.Abandon()
	m.shutdown()
	m.wg.Wait()
	m.release()
}

func (m *Master) shutdown() {
	m.stopOnce.Do(func() { close(m.stop) })
	m.active.Store(false)
	if m.grpc != nil {
		m.grpc.Stop()
	}
}

func (m *Master) release() {
	m.connMu.Lock()
	for _, c := range m.conns {
		c.Close()
	}
	m.conns = map[string]*grpc.ClientConn{}
	m.connMu.Unlock()
	if m.client != nil {
		m.client.Close()
	}
}

func (m *Master) stopped() bool {
	select {
	case <-m.stop:
		return true
	default:
		return false
	}
}

// run waits for the master lock, then runs the master until the session is lost.
func (m *Master) run() {
	defer m.wg.Done()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-m.stop:
		case <-m.sess.Expired():
		}
		cancel()
	}()

	lock, err := m.sess.AcquireWait(ctx, metadata.MasterPath)
	if err != nil {
		return
	}
	m.token.Store(lock.Token)
	// Publish where clients and tablet servers can reach the active master.
	if _, err := m.sess.PutEphemeral(ctx, metadata.MasterInfoPath, []byte(m.addr)); err != nil {
		return
	}
	for {
		if err := m.startup(ctx); err == nil {
			break
		} else if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(m.cfg.ReconcileInterval):
		}
	}
	m.active.Store(true)
	m.activate.Do(func() { close(m.activeCh) })

	var loops sync.WaitGroup
	loops.Add(1)
	go func() { defer loops.Done(); m.reconcileLoop(ctx) }()
	if m.cfg.BalanceInterval > 0 {
		loops.Add(1)
		go func() { defer loops.Done(); m.balanceLoop(ctx) }()
	}
	if m.cfg.GCInterval > 0 {
		loops.Add(1)
		go func() { defer loops.Done(); m.gcLoop(ctx) }()
	}
	<-ctx.Done()
	m.active.Store(false)
	loops.Wait()
}

// guard returns ErrNotActive unless this master may still act.
func (m *Master) guard() error {
	if !m.active.Load() || !m.sess.Valid() {
		return ErrNotActive
	}
	return nil
}

func (m *Master) admin(addr string) (pb.TabletServerClient, error) {
	m.connMu.Lock()
	defer m.connMu.Unlock()
	conn, ok := m.conns[addr]
	if !ok {
		var err error
		// TLS skipped for benchmarking; use credentials.NewTLS in production.
		conn, err = grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		m.conns[addr] = conn
	}
	return pb.NewTabletServerClient(conn), nil
}

// ---- the startup protocol ---------------------------------------------------------

// startup rebuilds the master's view of the cluster (Section 5.2): which servers
// are alive, what each is serving, and what tablets exist. It also bootstraps a
// cluster that has no METADATA yet, and makes sure the root tablet is served,
// since nothing else can be read until it is.
func (m *Master) startup(ctx context.Context) error {
	m.opMu.Lock()
	defer m.opMu.Unlock()
	return m.refresh(ctx, true)
}

// refresh brings the master's view up to date and assigns what is unassigned.
// With scan set it rereads METADATA; without, it only reconciles servers.
func (m *Master) refresh(ctx context.Context, scan bool) error {
	if err := m.guard(); err != nil && m.active.Load() {
		return err
	}
	changed, err := m.refreshServers(ctx)
	if err != nil {
		return err
	}
	if len(m.servers) == 0 {
		return errors.New("master: no tablet servers are registered")
	}
	// Nothing in METADATA can be read until the root tablet is served. Bootstrap
	// changes what servers are serving, so ask them only afterwards.
	if err := m.ensureBootstrapped(ctx); err != nil {
		return err
	}
	reported, unreachable := m.listServed(ctx)
	if err := m.ensureRoot(ctx, reported, unreachable); err != nil {
		return err
	}
	if !scan && !changed {
		// A cheap pass: assignments already known need only be checked against
		// what servers report.
		m.checkReports(reported, unreachable)
		return m.assignUnassigned(ctx)
	}

	// Scan METADATA in two steps: the METADATA tablets themselves first, because
	// the user tablets' descriptors live in them and they may need loading.
	metaDescs, err := m.scanDescriptors(ctx, "", metadata.RootTabletEnd)
	if err != nil {
		return err
	}
	m.rebuild(metaDescs, reported, unreachable, true)
	m.checkReports(reported, unreachable)
	if err := m.assignUnassigned(ctx); err != nil {
		return err
	}
	userDescs, err := m.scanDescriptors(ctx, metadata.RootTabletEnd, "")
	if err != nil {
		return err
	}
	m.rebuild(userDescs, reported, unreachable, false)
	m.checkReports(reported, unreachable)
	return m.assignUnassigned(ctx)
}

// refreshServers reads the servers directory. A server whose registration has
// gone has lost its session, so it is no longer serving (it checks its own lease
// before every request, and the client's view of a lease ends before the lock
// service's), and the tablets it held are unassigned.
func (m *Master) refreshServers(ctx context.Context) (changed bool, err error) {
	names, err := m.cfg.Lock.List(ctx, metadata.ServersDir)
	if err != nil {
		return false, err
	}
	live := map[string]*serverState{}
	for _, n := range names {
		f, err := m.cfg.Lock.Get(ctx, metadata.ServersDir+"/"+n)
		if errors.Is(err, lockservice.ErrNotFound) {
			continue
		}
		if err != nil {
			return false, err
		}
		var info pb.ServerInfo
		if err := proto.Unmarshal(f.Data, &info); err != nil {
			continue
		}
		live[n] = &serverState{id: n, addr: info.Address, logDir: info.LogDir, session: f.Owner}
	}
	for id, old := range m.servers {
		cur, ok := live[id]
		// A different session under the same name means the old instance died
		// and a new one registered.
		if ok && cur.session == old.session {
			continue
		}
		m.Stats.ServersLost.Add(1)
		m.deadAt[id] = time.Now()
		changed = true
		for _, t := range m.tablets {
			if t.server == id {
				t.server = ""
			}
		}
		delete(m.servers, id)
	}
	for id, s := range live {
		if _, ok := m.servers[id]; !ok {
			m.servers[id] = s
			changed = true
		}
	}
	return changed, nil
}

// listServed asks every live server what it is serving. A server that cannot be
// reached is returned in unreachable; the master does not guess what it holds.
func (m *Master) listServed(ctx context.Context) (reported map[string]map[tabletKey]string, unreachable map[string]bool) {
	reported = map[string]map[tabletKey]string{}
	unreachable = map[string]bool{}
	for id, s := range m.servers {
		tc, err := m.admin(s.addr)
		if err != nil {
			unreachable[id] = true
			continue
		}
		actx, cancel := context.WithTimeout(ctx, 2*time.Second)
		resp, err := tc.ListTablets(actx, &pb.ListTabletsRequest{})
		cancel()
		if err != nil {
			unreachable[id] = true
			continue
		}
		set := map[tabletKey]string{}
		for _, r := range resp.Tablets {
			set[tabletKey{r.Table, r.EndRow}] = r.StartRow
		}
		reported[id] = set
	}
	return reported, unreachable
}

// checkReports compares what servers say they serve with what the master
// believes. A live server is trusted to hold the tablets it was given: a tablet
// is only taken back after the server has failed to report it for MissingLimit
// checks in a row, since during a split or a move a server is briefly not serving
// a tablet it is about to, and assigning it elsewhere then would put it on two
// servers at once. A tablet's server dying is handled separately, when its
// registration disappears.
func (m *Master) checkReports(reported map[string]map[tabletKey]string, unreachable map[string]bool) {
	for _, t := range m.tablets {
		if t.server == "" || unreachable[t.server] {
			continue
		}
		if start, ok := reported[t.server][t.key()]; ok && start == t.desc.Start {
			t.missing = 0
			continue
		}
		t.missing++
		if t.missing >= m.cfg.MissingLimit {
			t.server, t.missing = "", 0
		}
	}
}

// ensureBootstrapped creates the root tablet and the first METADATA tablet in a
// cluster that has neither.
func (m *Master) ensureBootstrapped(ctx context.Context) error {
	_, err := m.cfg.Lock.Get(ctx, metadata.RootPath)
	if err == nil {
		return nil
	}
	if !errors.Is(err, lockservice.ErrNotFound) {
		return err
	}
	srvs := m.sortedServers()
	rootSrv, metaSrv := srvs[0], srvs[len(srvs)-1]
	root := metadata.Descriptor{Table: metadata.MetadataTable, Start: "", End: metadata.RootTabletEnd, Server: rootSrv.addr}
	meta := metadata.Descriptor{Table: metadata.MetadataTable, Start: metadata.RootTabletEnd, End: "", Server: metaSrv.addr}
	if err := m.assignRPC(ctx, rootSrv, root); err != nil {
		return fmt.Errorf("master: assigning the root tablet: %w", err)
	}
	// Nothing can locate the root tablet yet, so its first rows go straight to
	// its server.
	tc, err := m.admin(rootSrv.addr)
	if err != nil {
		return err
	}
	for _, d := range []metadata.Descriptor{root, meta} {
		muts := []*pb.Mutation{
			{Op: &pb.Mutation_SetCell{SetCell: &pb.SetCell{Family: metadata.FamilyTablet, Qualifier: metadata.QualMeta, Value: d.EncodeMeta()}}},
			{Op: &pb.Mutation_SetCell{SetCell: &pb.SetCell{Family: metadata.FamilyLoc, Qualifier: metadata.QualServer, Value: []byte(d.Server)}}},
		}
		if _, err := tc.Mutate(ctx, &pb.MutateRequest{Table: metadata.MetadataTable, Row: d.Key(), Mutations: muts}); err != nil {
			return fmt.Errorf("master: writing the root tablet's rows: %w", err)
		}
	}
	if _, err := m.cfg.Lock.Put(ctx, metadata.RootPath, []byte(rootSrv.addr), lockservice.PutOptions{}); err != nil {
		return err
	}
	return m.assignRPC(ctx, metaSrv, meta)
}

// ensureRoot makes sure some server serves the root tablet and that the lock
// service says which.
func (m *Master) ensureRoot(ctx context.Context, reported map[string]map[tabletKey]string, unreachable map[string]bool) error {
	rootKey := tabletKey{metadata.MetadataTable, metadata.RootTabletEnd}
	var holder *serverState
	for id, set := range reported {
		if start, ok := set[rootKey]; ok && start == "" {
			holder = m.servers[id]
		}
	}
	if holder == nil {
		for id := range unreachable {
			if t := m.tablets[rootKey]; t != nil && t.server == id {
				return fmt.Errorf("master: the server holding the root tablet is unreachable")
			}
		}
		holder = m.leastLoaded(nil)
		if holder == nil {
			return errors.New("master: no server can take the root tablet")
		}
		root := metadata.Descriptor{Table: metadata.MetadataTable, Start: "", End: metadata.RootTabletEnd}
		if err := m.assignRPC(ctx, holder, root); err != nil {
			return fmt.Errorf("master: reassigning the root tablet: %w", err)
		}
		m.Stats.Reassigns.Add(1)
	}
	f, err := m.cfg.Lock.Get(ctx, metadata.RootPath)
	if err != nil || string(f.Data) != holder.addr {
		if _, err := m.cfg.Lock.Put(ctx, metadata.RootPath, []byte(holder.addr), lockservice.PutOptions{}); err != nil {
			return err
		}
	}
	t := m.tablets[rootKey]
	if t == nil {
		t = &tabletState{desc: metadata.Descriptor{Table: metadata.MetadataTable, End: metadata.RootTabletEnd}}
		m.tablets[rootKey] = t
	}
	t.server = holder.id
	return nil
}

// scanDescriptors reads the METADATA rows in [start, end) and returns them as
// descriptors with their implied start rows.
func (m *Master) scanDescriptors(ctx context.Context, start, end string) ([]metadata.Descriptor, error) {
	var rows []metadata.Row
	err := m.client.Scan(ctx, metadata.MetadataTable, start, end, tablet.ReadOptions{}, 0, func(c cell.Cell) bool {
		if len(rows) == 0 || rows[len(rows)-1].Key != c.Key.Row {
			rows = append(rows, metadata.Row{Key: c.Key.Row, Columns: map[string][]byte{}})
		}
		rows[len(rows)-1].Columns[metadata.Column(c.Key.Family, c.Key.Qualifier)] = c.Value
		return true
	})
	if err != nil {
		return nil, err
	}
	var out []metadata.Descriptor
	prevTable, prevEnd := "", ""
	for _, r := range rows {
		d, err := metadata.ParseRow(r)
		if err != nil {
			if errors.Is(err, metadata.ErrNoDescriptor) {
				continue // a row with only a location, mid-way through being written
			}
			return nil, err
		}
		// A tablet starts where the one before it ends; the start recorded in its
		// own row may be out of date after a split.
		if d.Table != prevTable {
			prevEnd = ""
		}
		d.Start = prevEnd
		prevTable, prevEnd = d.Table, d.End
		out = append(out, d)
	}
	return out, nil
}

// rebuild replaces the master's record of tablets of the scanned class with what
// METADATA now says. Each tablet's server is, in order of preference: a server
// that reports serving exactly that tablet; the server the master already had it
// on, if that server is alive (the right half of a split keeps its key and its
// server); the server METADATA names, if one with that address is alive (the left
// half of a split is recorded that way). Matching on address rather than ID
// means a server that restarted under the same name, and so listens elsewhere,
// is not mistaken for the one that held the tablet.
func (m *Master) rebuild(descs []metadata.Descriptor, reported map[string]map[tabletKey]string, unreachable map[string]bool, metaClass bool) {
	byAddr := map[string]string{}
	for id, s := range m.servers {
		byAddr[s.addr] = id
	}
	next := map[tabletKey]*tabletState{}
	for k, t := range m.tablets {
		if (t.desc.Table == metadata.MetadataTable) != metaClass {
			next[k] = t
		}
	}
	for _, d := range descs {
		k := tabletKey{d.Table, d.End}
		ts := &tabletState{desc: d}
		prev := m.tablets[k]
		for id, set := range reported {
			if start, ok := set[k]; ok && start == d.Start {
				ts.server = id
			}
		}
		if ts.server == "" && prev != nil && prev.server != "" && m.servers[prev.server] != nil {
			ts.server, ts.missing = prev.server, prev.missing
		}
		if ts.server == "" {
			if id, ok := byAddr[d.Server]; ok {
				ts.server = id
			}
		}
		next[k] = ts
	}
	m.tablets = next
}

func (m *Master) sortedServers() []*serverState {
	out := make([]*serverState, 0, len(m.servers))
	for _, s := range m.servers {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].id < out[j].id })
	return out
}

func (m *Master) load(id string) int {
	n := 0
	for _, t := range m.tablets {
		if t.server == id {
			n++
		}
	}
	return n
}

// currentRedo returns the redo points METADATA holds for a tablet now. The
// master's copy of a descriptor can predate the flush a stopping server did on
// its way out, and deciding what to sort from the old redo points sorts logs
// with nothing left to replay. If the row cannot be read the cached copy is the
// best there is: the server that loads the tablet reads its own manifest, so a
// stale answer here costs time, not correctness.
func (m *Master) currentRedo(ctx context.Context, d metadata.Descriptor) map[string]uint64 {
	rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cells, err := m.client.Read(rctx, metadata.MetadataTable, d.Key(), tablet.ReadOptions{
		Columns: []tablet.ColumnFilter{{Family: metadata.FamilyTablet, Qualifier: metadata.QualMeta}},
	})
	if err != nil || len(cells) == 0 {
		return d.Redo
	}
	var md pb.TabletMetadata
	if proto.Unmarshal(cells[0].Value, &md) != nil {
		return d.Redo
	}
	return metadata.FromProto(&md).Redo
}

// leastLoaded returns the live server with the fewest tablets, skipping any in
// exclude.
func (m *Master) leastLoaded(exclude map[string]bool) *serverState {
	var best *serverState
	bestLoad := 0
	for _, s := range m.sortedServers() {
		if exclude[s.id] {
			continue
		}
		if l := m.load(s.id); best == nil || l < bestLoad {
			best, bestLoad = s, l
		}
	}
	return best
}

// ---- assignment -----------------------------------------------------------------

func (m *Master) assignRPC(ctx context.Context, s *serverState, d metadata.Descriptor) error {
	_, err := m.assignRPCStats(ctx, s, d)
	return err
}

func (m *Master) assignRPCStats(ctx context.Context, s *serverState, d metadata.Descriptor) (*pb.TabletAssignResponse, error) {
	tc, err := m.admin(s.addr)
	if err != nil {
		return nil, err
	}
	m.Stats.Assigns.Add(1)
	actx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	return tc.TabletAssign(actx, &pb.TabletAssignRequest{Tablet: d.Proto(), MasterToken: m.token.Load()})
}

// assignUnassigned gives every unassigned tablet a server. METADATA tablets go
// before ordinary ones, because loading an ordinary tablet reads METADATA.
func (m *Master) assignUnassigned(ctx context.Context) error {
	var todo []*tabletState
	for _, t := range m.tablets {
		if t.server == "" {
			todo = append(todo, t)
		}
	}
	sort.Slice(todo, func(i, j int) bool {
		a, b := todo[i], todo[j]
		am, bm := a.desc.Table == metadata.MetadataTable, b.desc.Table == metadata.MetadataTable
		if am != bm {
			return am
		}
		if a.desc.Table != b.desc.Table {
			return a.desc.Table < b.desc.Table
		}
		return a.desc.Start < b.desc.Start
	})
	var firstErr error
	for _, t := range todo {
		if err := m.guard(); err != nil && m.active.Load() {
			return err
		}
		// If the tablet has unflushed data in a dead server's log, have that log
		// sorted first so the tablet reads only its own slice of it.
		var sortTime time.Duration
		dead := m.deadLogsToRecover(m.currentRedo(ctx, t.desc))
		for _, dir := range dead {
			d, err := m.ensureSorted(ctx, dir)
			sortTime += d
			if err != nil && firstErr == nil {
				firstErr = err // the tablet will read the whole log instead
			}
		}
		tried := map[string]bool{}
		for {
			s := m.leastLoaded(tried)
			if s == nil {
				if firstErr == nil {
					firstErr = fmt.Errorf("master: no server accepted tablet %q [%q,%q)", t.desc.Table, t.desc.Start, t.desc.End)
				}
				break
			}
			tried[s.id] = true
			assignStart := time.Now()
			resp, err := m.assignRPCStats(ctx, s, t.desc)
			if err != nil {
				if firstErr == nil {
					firstErr = err
				}
				continue
			}
			var ev *RecoveryEvent
			if resp.ReadOtherLogs && len(dead) > 0 {
				ev = &RecoveryEvent{
					Table: t.desc.Table, Start: t.desc.Start, End: t.desc.End,
					DeadServer: logOwner(dead[0]), DetectedAt: m.deadAt[logOwner(dead[0])],
					SortDuration: sortTime, AssignDuration: time.Since(assignStart),
					ReplayDuration: time.Duration(resp.ReplayMicros) * time.Microsecond,
					Replayed:       resp.ReplayedRecords, UsedSortedLogs: resp.UsedSortedLogs,
				}
			}
			if err := m.recordLocation(ctx, t.desc, s.addr); err != nil {
				if firstErr == nil {
					firstErr = err
				}
				// The server has the tablet; remember that, and retry the write later.
			}
			if ev != nil {
				ev.CompletedAt = time.Now()
				m.recordRecovery(*ev)
			}
			t.server = s.id
			m.Stats.TabletsAssigned.Add(1)
			if t.desc.Server != "" && t.desc.Server != s.addr {
				m.Stats.Reassigns.Add(1)
			}
			t.desc.Server = s.addr
			break
		}
	}
	return firstErr
}

// recordLocation writes the assignment into METADATA. The root tablet's location
// lives in the lock service instead.
func (m *Master) recordLocation(ctx context.Context, d metadata.Descriptor, addr string) error {
	if d.Table == metadata.MetadataTable && d.Start == "" {
		_, err := m.cfg.Lock.Put(ctx, metadata.RootPath, []byte(addr), lockservice.PutOptions{})
		return err
	}
	_, err := m.client.Mutate(ctx, metadata.MetadataTable, d.Key(), []tablet.Mutation{
		tablet.Set(metadata.FamilyLoc, metadata.QualServer, []byte(addr)),
	})
	return err
}

// ---- the running loop ------------------------------------------------------------

func (m *Master) reconcileLoop(ctx context.Context) {
	tick := time.NewTicker(m.cfg.ReconcileInterval)
	defer tick.Stop()
	lastScan := time.Now()
	for {
		scan := false
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			scan = time.Since(lastScan) >= m.cfg.ScanInterval
		case <-m.scanNow:
			scan = true
		}
		m.opMu.Lock()
		if ctx.Err() == nil {
			if err := m.refresh(ctx, scan); err == nil && scan {
				lastScan = time.Now()
			}
		}
		m.opMu.Unlock()
	}
}

// ScanNow asks the master to reread METADATA soon.
func (m *Master) ScanNow() {
	select {
	case m.scanNow <- struct{}{}:
	default:
	}
}

// ---- inspection -------------------------------------------------------------------

// Assignment is a tablet and the server serving it.
type Assignment struct {
	Table, Start, End string
	Server            string // server ID; empty if unassigned
}

// Assignments returns the master's current view of every tablet.
func (m *Master) Assignments() []Assignment {
	m.opMu.Lock()
	defer m.opMu.Unlock()
	var out []Assignment
	for _, t := range m.tablets {
		out = append(out, Assignment{t.desc.Table, t.desc.Start, t.desc.End, t.server})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Table != out[j].Table {
			return out[i].Table < out[j].Table
		}
		return out[i].Start < out[j].Start
	})
	return out
}

// LiveServers returns the IDs of the servers the master considers alive.
func (m *Master) LiveServers() []string {
	m.opMu.Lock()
	defer m.opMu.Unlock()
	var out []string
	for _, s := range m.sortedServers() {
		out = append(out, s.id)
	}
	return out
}
