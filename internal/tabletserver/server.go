// Package tabletserver implements a Bigtable tablet server (Sections 5.1 to
// 5.3). It serves reads and writes for a set of tablets that the master assigns
// to it, with one commit log shared by all of them.
//
// A tablet server registers by creating a uniquely named file in the servers
// directory of the lock service and acquiring an exclusive lock on it (Section
// 5.2). The master watches that directory to find live servers, and uses the
// lock to decide a server is dead. A server that can no longer renew its session
// stops serving at once, which is what lets the master reassign its tablets
// without two servers ever accepting writes for the same rows.
package tabletserver

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	"github.com/tusharshrivastava62/bigtable-go/internal/client"
	"github.com/tusharshrivastava62/bigtable-go/internal/commitlog"
	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
	"github.com/tusharshrivastava62/bigtable-go/internal/lockservice"
	"github.com/tusharshrivastava62/bigtable-go/internal/metadata"
	pb "github.com/tusharshrivastava62/bigtable-go/internal/proto"
	"github.com/tusharshrivastava62/bigtable-go/internal/sstable"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
	"github.com/tusharshrivastava62/bigtable-go/internal/wire"
)

// Config configures a tablet server.
type Config struct {
	// ID names the server in the lock service and names its commit log
	// directory. A server restarted with the same ID replays its own log.
	// Default "ts-<port>".
	ID         string
	ListenAddr string // default 127.0.0.1:0
	FS         gfs.FS
	Lock       lockservice.Store
	// SessionTTL is the lock service lease. Default 3s.
	SessionTTL time.Duration

	MemtableBytes int64
	// BlockCacheBytes is the memory shared by all of this server's tablets for
	// recently read SSTable blocks. Zero disables the cache.
	BlockCacheBytes int64
	// DedupWindow is how long a tablet remembers an applied mutation's ID, so that
	// a retry within it is not applied again. Default 10 minutes.
	DedupWindow time.Duration
	// SplitBytes is the size of a tablet's own SSTables at which the server splits
	// it in two (Section 5: tablets are typically 100 to 200MB). Zero disables
	// splitting.
	SplitBytes int64
	// SplitCheckInterval is how often tablets are checked. Default 200ms.
	SplitCheckInterval time.Duration
	SSTable            sstable.WriterOptions
	Policy             tablet.Policy
	// NoAutoCompact turns off background compaction.
	NoAutoCompact bool
	CommitLog     commitlog.Options
}

// TabletInfo describes a tablet a server is serving.
type TabletInfo struct {
	Table      string
	Start, End string
}

// Server is a tablet server.
type Server struct {
	cache  *sstable.BlockCache
	cfg    Config
	id     string
	addr   string
	log    *commitlog.Log
	client *client.Client
	sess   *lockservice.Session
	grpc   *grpc.Server
	lis    net.Listener

	// adminMu serializes the operations that change which tablets the server
	// serves: assign, unassign and split.
	adminMu sync.Mutex

	mu      sync.RWMutex
	tablets map[string][]*served // by table, sorted by start row
	schemas map[string]map[string]tablet.FamilyPolicy

	// Test hooks; see export_test.go.
	hookBeforeMutate func(row string)
	hookBeforeClose  func()
	// Stats counts work the server did on the master's behalf.
	sortedSegments atomic.Int64
	// hookAfterSplitCommit runs after a split is committed in METADATA and before
	// the server loads the children.
	hookAfterSplitCommit func()

	quit     chan struct{} // closed when the server begins to shut down
	quitOnce sync.Once

	serving atomic.Bool
	stopped atomic.Bool
	lost    chan struct{} // closed when the lease is lost
	wg      sync.WaitGroup
}

// served is a tablet this server is serving. gate lets Unassign wait for
// in-flight requests after taking the tablet out of service.
type served struct {
	t       *tablet.Tablet
	table   string
	start   string
	end     string
	gate    sync.RWMutex
	retired bool
}

func (s *served) contains(row string) bool {
	return row >= s.start && (s.end == "" || row < s.end)
}

// New creates a tablet server. Call Start to run it.
func New(cfg Config) (*Server, error) {
	if cfg.FS == nil || cfg.Lock == nil {
		return nil, errors.New("tabletserver: FS and Lock are required")
	}
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = "127.0.0.1:0"
	}
	if cfg.SessionTTL <= 0 {
		cfg.SessionTTL = 3 * time.Second
	}
	if cfg.MemtableBytes <= 0 {
		cfg.MemtableBytes = tablet.DefaultMemtableBytes
	}
	var cache *sstable.BlockCache
	if cfg.BlockCacheBytes > 0 {
		cache = sstable.NewBlockCache(cfg.BlockCacheBytes)
	}
	return &Server{
		cache: cache,
		cfg:   cfg, tablets: map[string][]*served{}, schemas: map[string]map[string]tablet.FamilyPolicy{},
		lost: make(chan struct{}), quit: make(chan struct{}),
	}, nil
}

// Addr returns the address the server listens on.
func (s *Server) Addr() string { return s.addr }

// ID returns the server's identifier.
func (s *Server) ID() string { return s.id }

// LogDir returns the directory of the server's commit log.
func (s *Server) LogDir() string { return "logs/" + s.id }

// Lost is closed if the server's lock service session is lost, after which it
// serves nothing.
func (s *Server) Lost() <-chan struct{} { return s.lost }

// Start opens the commit log, registers with the lock service and begins
// serving.
func (s *Server) Start(ctx context.Context) error {
	lis, err := net.Listen("tcp", s.cfg.ListenAddr)
	if err != nil {
		return err
	}
	s.lis = lis
	s.addr = lis.Addr().String()
	s.id = s.cfg.ID
	if s.id == "" {
		_, port, _ := net.SplitHostPort(s.addr)
		s.id = "ts-" + port
	}
	if s.log, err = commitlog.Open(s.cfg.FS, s.LogDir(), s.cfg.CommitLog); err != nil {
		lis.Close()
		return err
	}
	s.client = client.New(s.cfg.Lock, client.Options{})

	// Register (Section 5.2): a uniquely named ephemeral file, locked
	// exclusively. If another instance holds the lock, this ID is in use.
	if s.sess, err = lockservice.OpenSession(ctx, s.cfg.Lock, s.cfg.SessionTTL, nil); err != nil {
		s.abort()
		return err
	}
	path := metadata.ServersDir + "/" + s.id
	info, _ := proto.Marshal(&pb.ServerInfo{Address: s.addr, LogDir: s.LogDir()})
	if _, err := s.sess.PutEphemeral(ctx, path, info); err != nil {
		s.abort()
		return err
	}
	lock, _, err := s.sess.TryLock(ctx, path)
	if err != nil || lock == nil {
		s.abort()
		if err == nil {
			err = fmt.Errorf("tabletserver: %s is already registered", s.id)
		}
		return err
	}

	// TODO(Section 4, access control): connections are unauthenticated and
	// unencrypted, here and in every grpc.NewClient call in the repository. Server
	// credentials (grpc.Creds) go on this line and client credentials in the dial
	// options of client.Options; the paper keeps access control lists in Chubby
	// files, which would be files in the lock service. There is no authorization.
	s.grpc = grpc.NewServer()
	pb.RegisterTabletServerServer(s.grpc, &rpc{s: s})
	s.serving.Store(true)
	s.wg.Add(2)
	go func() { defer s.wg.Done(); s.grpc.Serve(lis) }()
	go s.watchLease()
	if s.cfg.SplitBytes > 0 {
		s.wg.Add(1)
		go s.splitLoop()
	}
	return nil
}

func (s *Server) abort() {
	if s.sess != nil {
		s.sess.Abandon()
	}
	if s.log != nil {
		s.log.Close()
	}
	if s.client != nil {
		s.client.Close()
	}
	s.lis.Close()
}

// watchLease stops the server serving the moment its session is lost.
func (s *Server) watchLease() {
	defer s.wg.Done()
	<-s.sess.Expired()
	if s.stopped.Load() {
		return
	}
	s.signalQuit()
	s.serving.Store(false)
	s.cutOff(false)
	close(s.lost) // after the tablets are gone, so Lost means nothing is served
}

func (s *Server) signalQuit() { s.quitOnce.Do(func() { close(s.quit) }) }

// ok reports whether the server may serve. It checks the client's own view of
// the lease, which ends before the lock service's does.
func (s *Server) ok() error {
	if !s.serving.Load() || !s.sess.Valid() {
		return wire.ErrNotServing
	}
	return nil
}

// Stop shuts the server down cleanly: each tablet is flushed, so another
// server can load it with nothing to replay, and the session is closed so the
// master sees the server go at once.
//
// Flushing a tablet writes its new SSTable list to METADATA, and METADATA
// tablets may be on this very server. So the server keeps serving while it
// drains: user tablets first, then METADATA tablets, the root tablet last, and
// only then stops accepting requests.
func (s *Server) Stop(ctx context.Context) error {
	if !s.stopped.CompareAndSwap(false, true) {
		return nil
	}
	s.signalQuit()
	s.retireAll(true)
	s.serving.Store(false)
	s.release()
	err := s.sess.Close(ctx)
	s.wg.Wait()
	return err
}

// Crash stops the server the way a killed process stops: nothing is flushed and
// the lock service is not told. The session is left to expire.
func (s *Server) Crash() {
	if !s.stopped.CompareAndSwap(false, true) {
		return
	}
	s.signalQuit()
	s.serving.Store(false)
	s.sess.Abandon()
	s.cutOff(false)
	s.wg.Wait()
}

// cutOff stops serving immediately and drops every tablet.
func (s *Server) cutOff(flush bool) {
	if s.grpc != nil {
		s.grpc.Stop()
	}
	s.retireAll(flush)
	s.release()
}

// retireAll takes every tablet out of service, optionally flushing each. A
// tablet's manifest lives in METADATA, whose tablets may be on this server too,
// so when flushing, tablets of ordinary tables go first, then METADATA tablets,
// and the root tablet, which the others depend on, goes last. Each tablet stays
// findable until its own turn.
func (s *Server) retireAll(flush bool) {
	s.mu.RLock()
	var all []*served
	for _, ts := range s.tablets {
		all = append(all, ts...)
	}
	s.mu.RUnlock()
	rank := func(st *served) int {
		switch {
		case st.table != metadata.MetadataTable:
			return 0
		case st.start != "":
			return 1
		}
		return 2
	}
	sort.SliceStable(all, func(i, j int) bool { return rank(all[i]) < rank(all[j]) })
	for _, st := range all {
		st.gate.Lock() // wait for requests already inside the tablet
		st.retired = true
		if flush {
			st.t.MinorCompaction()
		}
		s.remove(st)
		st.t.Close()
		st.gate.Unlock()
	}
}

// remove takes a tablet out of the server's table of tablets.
func (s *Server) remove(st *served) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ts := s.tablets[st.table]
	for i, x := range ts {
		if x == st {
			ts = append(ts[:i:i], ts[i+1:]...)
			break
		}
	}
	if len(ts) == 0 {
		// Forget the schema with the last tablet, so a table that is deleted and
		// created again with different column families is not read with the old.
		delete(s.tablets, st.table)
		delete(s.schemas, st.table)
		return
	}
	s.tablets[st.table] = ts
}

// FlushTablets writes the memtable of every tablet of an ordinary table out as
// an SSTable while the server keeps serving. A cluster being shut down calls it
// on every server before stopping any of them, while METADATA is still
// reachable everywhere.
func (s *Server) FlushTablets() error {
	s.mu.RLock()
	var all []*served
	for table, ts := range s.tablets {
		if table != metadata.MetadataTable {
			all = append(all, ts...)
		}
	}
	s.mu.RUnlock()
	var first error
	for _, st := range all {
		if err := st.t.MinorCompaction(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// release closes the server's remaining resources.
func (s *Server) release() {
	if s.grpc != nil {
		s.grpc.Stop()
	}
	if s.log != nil {
		s.log.Close()
	}
	if s.client != nil {
		s.client.Close()
	}
}

// Tablets lists the tablets the server is serving.
func (s *Server) Tablets() []TabletInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []TabletInfo
	for table, ts := range s.tablets {
		for _, st := range ts {
			out = append(out, TabletInfo{Table: table, Start: st.start, End: st.end})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Table != out[j].Table {
			return out[i].Table < out[j].Table
		}
		return out[i].Start < out[j].Start
	})
	return out
}

// SortedSegments returns how many commit log segments the server has sorted for
// the master.
func (s *Server) SortedSegments() int64 { return s.sortedSegments.Load() }

// Log returns the server's commit log, for tests and tools.
func (s *Server) Log() *commitlog.Log { return s.log }

// Tablet returns the tablet that serves row, for tests and tools.
func (s *Server) Tablet(table, row string) *tablet.Tablet {
	if st := s.find(table, row); st != nil {
		return st.t
	}
	return nil
}

func (s *Server) find(table, row string) *served {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ts := s.tablets[table]
	i := sort.Search(len(ts), func(i int) bool { return ts[i].start > row })
	if i == 0 {
		return nil
	}
	if st := ts[i-1]; st.contains(row) {
		return st
	}
	return nil
}

// ---- tablet assignment ----------------------------------------------------------

// tabletDir is where a tablet writes its own SSTables. It is keyed by the whole
// row range, so a tablet never shares a directory with the tablet it was split
// from, and the parent's files are recognizably someone else's.
func tabletDir(table, start, end string) string {
	enc := func(s, empty string) string {
		if s == "" {
			return empty
		}
		return hex.EncodeToString([]byte(s))
	}
	return fmt.Sprintf("tablets/%s/%s-%s", table, enc(start, "min"), enc(end, "max"))
}

var metadataFamilies = map[string]tablet.FamilyPolicy{metadata.FamilyTablet: {}, metadata.FamilyLoc: {}}

func (s *Server) familiesFor(ctx context.Context, table string) (map[string]tablet.FamilyPolicy, error) {
	if table == metadata.MetadataTable {
		return metadataFamilies, nil
	}
	s.mu.RLock()
	f, ok := s.schemas[table]
	s.mu.RUnlock()
	if ok {
		return f, nil
	}
	file, err := s.cfg.Lock.Get(ctx, metadata.TablesDir+"/"+table)
	if err != nil {
		return nil, fmt.Errorf("tabletserver: schema of %q: %w", table, err)
	}
	var schema pb.TableSchema
	if err := proto.Unmarshal(file.Data, &schema); err != nil {
		return nil, err
	}
	fams := map[string]tablet.FamilyPolicy{}
	for _, fs := range schema.Families {
		fams[fs.Name] = tablet.FamilyPolicy{
			MaxVersions: int(fs.MaxVersions), MaxAge: time.Duration(fs.MaxAgeMicros) * time.Microsecond,
		}
	}
	s.mu.Lock()
	s.schemas[table] = fams
	s.mu.Unlock()
	return fams, nil
}

// assign loads a tablet (Section 5.2). Assigning a tablet the server already
// serves is a no-op, so the master can repeat a request whose answer it lost.
func (s *Server) assign(ctx context.Context, r *pb.TabletRange) error {
	s.adminMu.Lock()
	defer s.adminMu.Unlock()
	return s.assignLocked(ctx, r)
}

func (s *Server) assignLocked(ctx context.Context, r *pb.TabletRange) error {
	if err := s.ok(); err != nil {
		return err
	}
	if st := s.find(r.Table, r.StartRow); st != nil && st.start == r.StartRow && st.end == r.EndRow {
		return nil
	}
	fams, err := s.familiesFor(ctx, r.Table)
	if err != nil {
		return err
	}
	var store tablet.ManifestStore
	if r.Table == metadata.MetadataTable && r.StartRow == "" {
		// The root tablet's own description cannot live in the root tablet.
		store = tablet.NewFileStore(s.cfg.FS, "root/MANIFEST")
	} else {
		store = &metaStore{c: s.client, table: r.Table, start: r.StartRow, end: r.EndRow}
	}
	t, err := tablet.Open(tablet.Options{
		Table: r.Table, StartRow: r.StartRow, EndRow: r.EndRow,
		FS: s.cfg.FS, Dir: tabletDir(r.Table, r.StartRow, r.EndRow), Store: store, Log: s.log,
		Families: fams, MemtableBytes: s.cfg.MemtableBytes, SSTable: s.cfg.SSTable,
		Policy: s.cfg.Policy, AutoCompact: !s.cfg.NoAutoCompact, DedupWindow: s.cfg.DedupWindow, BlockCache: s.cache,
	})
	if err != nil {
		return err
	}
	st := &served{t: t, table: r.Table, start: r.StartRow, end: r.EndRow}
	s.mu.Lock()
	ts := append(s.tablets[r.Table], st)
	sort.Slice(ts, func(i, j int) bool { return ts[i].start < ts[j].start })
	s.tablets[r.Table] = ts
	s.mu.Unlock()
	return nil
}

// unassign stops serving a tablet and returns its final description. As in
// Section 6 (speeding up tablet recovery), the server first compacts its
// memtable while still serving, stops serving, and compacts again to capture
// what arrived meanwhile, so the next server needs no commit log.
func (s *Server) unassign(ctx context.Context, r *pb.TabletRange) (*pb.TabletMetadata, error) {
	s.adminMu.Lock()
	defer s.adminMu.Unlock()
	st := s.find(r.Table, r.StartRow)
	if st == nil || st.start != r.StartRow || st.end != r.EndRow {
		return nil, tablet.ErrWrongTablet
	}
	if err := st.t.MinorCompaction(); err != nil {
		return nil, err
	}
	s.remove(st)
	st.gate.Lock() // waits for requests already inside the tablet
	st.retired = true
	err := st.t.MinorCompaction()
	m := st.t.Manifest()
	if h := s.hookBeforeClose; h != nil {
		h()
	}
	st.t.Close()
	st.gate.Unlock()
	if err != nil {
		return nil, err
	}
	d := metadata.Descriptor{
		Table: r.Table, Start: r.StartRow, End: r.EndRow,
		SSTables: m.SSTables, Redo: m.Redo, NextFile: m.NextFile,
	}
	return d.Proto(), nil
}

// ---- manifests in METADATA -------------------------------------------------------

// metaStore keeps a tablet's SSTable list and redo point in its METADATA row
// (Section 5.3), reading and writing it through the client library.
type metaStore struct {
	c          *client.Client
	table      string
	start, end string
}

func (m *metaStore) key() string { return metadata.RowKey(m.table, m.end) }

func (m *metaStore) Load() (tablet.Manifest, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cells, err := m.c.Read(ctx, metadata.MetadataTable, m.key(), tablet.ReadOptions{
		Columns: []tablet.ColumnFilter{{Family: metadata.FamilyTablet, Qualifier: metadata.QualMeta}},
	})
	if err != nil {
		return tablet.Manifest{}, false, err
	}
	if len(cells) == 0 {
		return tablet.Manifest{}, false, nil
	}
	var md pb.TabletMetadata
	if err := proto.Unmarshal(cells[0].Value, &md); err != nil {
		return tablet.Manifest{}, false, err
	}
	d := metadata.FromProto(&md)
	next := d.NextFile
	if next == 0 {
		next = 1
	}
	return tablet.Manifest{
		Table: m.table, StartRow: []byte(m.start), EndRow: []byte(m.end),
		SSTables: d.SSTables, Redo: d.Redo, NextFile: next,
	}, true, nil
}

func (m *metaStore) Save(man tablet.Manifest) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	d := metadata.Descriptor{
		Table: m.table, Start: m.start, End: m.end,
		SSTables: man.SSTables, Redo: man.Redo, NextFile: man.NextFile,
	}
	_, err := m.c.Mutate(ctx, metadata.MetadataTable, m.key(), []tablet.Mutation{
		tablet.Set(metadata.FamilyTablet, metadata.QualMeta, d.EncodeMeta()),
	})
	return err
}

// ---- gRPC handlers --------------------------------------------------------------

type rpc struct {
	pb.UnimplementedTabletServerServer
	s *Server
}

// enter finds the tablet for a request and holds its gate for the request's
// duration.
func (r *rpc) enter(table, row string) (*served, error) {
	if err := r.s.ok(); err != nil {
		return nil, wire.ToStatus(err)
	}
	st := r.s.find(table, row)
	if st == nil {
		return nil, wire.ToStatus(tablet.ErrWrongTablet)
	}
	st.gate.RLock()
	if st.retired {
		st.gate.RUnlock()
		return nil, wire.ToStatus(tablet.ErrWrongTablet)
	}
	return st, nil
}

func (r *rpc) Read(ctx context.Context, req *pb.ReadRequest) (*pb.ReadResponse, error) {
	st, err := r.enter(req.Table, req.Row)
	if err != nil {
		return nil, err
	}
	defer st.gate.RUnlock()
	cells, err := st.t.Read(req.Row, wire.ReadOptionsFromProto(req.Options))
	if err != nil {
		return nil, wire.ToStatus(err)
	}
	out := &pb.ReadResponse{Cells: make([]*pb.Cell, len(cells))}
	for i, c := range cells {
		out.Cells[i] = wire.CellToProto(c)
	}
	return out, nil
}

func (r *rpc) Mutate(ctx context.Context, req *pb.MutateRequest) (*pb.MutateResponse, error) {
	st, err := r.enter(req.Table, req.Row)
	if err != nil {
		return nil, err
	}
	defer st.gate.RUnlock()
	if h := r.s.hookBeforeMutate; h != nil {
		h(req.Row)
	}
	muts := make([]tablet.Mutation, len(req.Mutations))
	for i, pm := range req.Mutations {
		if muts[i], err = wire.MutationFromProto(pm); err != nil {
			return nil, err
		}
	}
	// Re-check the lease after taking the tablet: the write is acknowledged only
	// if the server could still have been serving when it finished.
	var ts int64
	var dup bool
	applied := true
	if len(req.Checks) == 0 {
		ts, dup, err = st.t.MutateWithID(req.Row, muts, req.RequestId)
	} else {
		checks := make([]tablet.Check, len(req.Checks))
		for i, c := range req.Checks {
			checks[i] = tablet.Check{Family: c.Family, Qualifier: c.Qualifier, Timestamp: c.TimestampMicros}
		}
		ts, applied, dup, err = st.t.MutateIf(req.Row, checks, muts, req.RequestId)
	}
	if err != nil {
		return nil, wire.ToStatus(err)
	}
	if err := r.s.ok(); err != nil {
		return nil, wire.ToStatus(err)
	}
	return &pb.MutateResponse{CommitTimestampMicros: ts, Duplicate: dup, Applied: applied}, nil
}

const scanBatch = 512

func (r *rpc) ScanRange(req *pb.ScanRangeRequest, stream pb.TabletServer_ScanRangeServer) error {
	st, err := r.enter(req.Table, req.StartRow)
	if err != nil {
		return err
	}
	defer st.gate.RUnlock()
	// The range must lie within this tablet unless the caller asked for clamping.
	// An empty end row means the end of the table, so it only fits the last tablet.
	if !req.ClampToTablet && st.end != "" && (req.EndRow == "" || req.EndRow > st.end) {
		return wire.ToStatus(tablet.ErrWrongTablet)
	}
	var batch []*pb.Cell
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := stream.Send(&pb.ScanRangeResponse{Cells: batch})
		batch = nil
		return err
	}
	var sendErr error
	scanErr := st.t.Scan(req.StartRow, req.EndRow, wire.ReadOptionsFromProto(req.Options), req.RowLimit, func(c cell.Cell) bool {
		batch = append(batch, wire.CellToProto(c))
		if len(batch) >= scanBatch {
			if sendErr = flush(); sendErr != nil {
				return false
			}
		}
		return true
	})
	if sendErr != nil {
		return sendErr
	}
	if scanErr != nil {
		return wire.ToStatus(scanErr)
	}
	return flush()
}

// checkMaster refuses a request from a master that has been replaced. The token
// is the lock service's fencing token for the master lock, so a master that was
// paused past its lease and has not noticed is turned away here.
func (s *Server) checkMaster(ctx context.Context, token uint64) error {
	if token == 0 {
		return nil
	}
	if err := s.cfg.Lock.CheckLock(ctx, metadata.MasterPath, token); err != nil {
		if errors.Is(err, lockservice.ErrFenced) {
			return wire.ErrStaleMaster
		}
		return err
	}
	return nil
}

func (r *rpc) ListTablets(ctx context.Context, req *pb.ListTabletsRequest) (*pb.ListTabletsResponse, error) {
	if err := r.s.ok(); err != nil {
		return nil, wire.ToStatus(err)
	}
	out := &pb.ListTabletsResponse{}
	for _, ti := range r.s.Tablets() {
		out.Tablets = append(out.Tablets, &pb.TabletRange{Table: ti.Table, StartRow: ti.Start, EndRow: ti.End})
	}
	return out, nil
}

func (r *rpc) TabletAssign(ctx context.Context, req *pb.TabletAssignRequest) (*pb.TabletAssignResponse, error) {
	if err := r.s.checkMaster(ctx, req.MasterToken); err != nil {
		return nil, wire.ToStatus(err)
	}
	rg := req.GetTablet().GetRange()
	if rg == nil {
		return nil, status.Error(codes.InvalidArgument, "tablet range required")
	}
	if err := r.s.assign(ctx, rg); err != nil {
		return nil, wire.ToStatus(err)
	}
	resp := &pb.TabletAssignResponse{}
	if st := r.s.find(rg.Table, rg.StartRow); st != nil {
		os := st.t.OpenStats()
		resp.ReplayedRecords = os.Replayed
		resp.ReplayMicros = os.ReplayDuration.Microseconds()
		resp.OpenMicros = os.Duration.Microseconds()
		resp.ReadOtherLogs = os.OtherLogs
		resp.UsedSortedLogs = os.SortedLogs
	}
	return resp, nil
}

// SortLogSegment sorts one segment of a dead server's commit log for the master
// (Section 6). Many servers do this at once, each taking a share of the segments.
func (r *rpc) SortLogSegment(ctx context.Context, req *pb.SortLogSegmentRequest) (*pb.SortLogSegmentResponse, error) {
	if err := r.s.checkMaster(ctx, req.MasterToken); err != nil {
		return nil, wire.ToStatus(err)
	}
	if err := r.s.ok(); err != nil {
		return nil, wire.ToStatus(err)
	}
	n, err := commitlog.SortSegment(r.s.cfg.FS, req.Src, req.Dst)
	if err != nil {
		return nil, wire.ToStatus(err)
	}
	r.s.sortedSegments.Add(1)
	return &pb.SortLogSegmentResponse{Records: int64(n)}, nil
}

// TrimLog deletes closed segments of this server's own commit log that every
// tablet has flushed past.
func (r *rpc) TrimLog(ctx context.Context, req *pb.TrimLogRequest) (*pb.TrimLogResponse, error) {
	if err := r.s.checkMaster(ctx, req.MasterToken); err != nil {
		return nil, wire.ToStatus(err)
	}
	if err := r.s.ok(); err != nil {
		return nil, wire.ToStatus(err)
	}
	removed, err := r.s.log.TrimTo(req.MinSeq)
	if err != nil {
		return nil, wire.ToStatus(err)
	}
	return &pb.TrimLogResponse{Removed: removed}, nil
}

func (r *rpc) TabletUnassign(ctx context.Context, req *pb.TabletUnassignRequest) (*pb.TabletUnassignResponse, error) {
	if err := r.s.checkMaster(ctx, req.MasterToken); err != nil {
		return nil, wire.ToStatus(err)
	}
	if req.Range == nil {
		return nil, status.Error(codes.InvalidArgument, "tablet range required")
	}
	md, err := r.s.unassign(ctx, req.Range)
	if err != nil {
		return nil, wire.ToStatus(err)
	}
	return &pb.TabletUnassignResponse{Tablet: md}, nil
}

// ---- splitting -----------------------------------------------------------------

// splitLoop splits tablets that have grown past SplitBytes. In the paper the
// tablet server initiates splits, because it is the one that knows how big a
// tablet is (Section 5.2).
func (s *Server) splitLoop() {
	defer s.wg.Done()
	interval := s.cfg.SplitCheckInterval
	if interval <= 0 {
		interval = 200 * time.Millisecond
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
		case <-s.quit:
			return
		}
		if s.ok() != nil {
			continue
		}
		s.mu.RLock()
		var big []*served
		for table, ts := range s.tablets {
			if table == metadata.MetadataTable {
				continue // METADATA tablets are not split here
			}
			for _, st := range ts {
				if st.t.OwnedBytes() >= s.cfg.SplitBytes {
					big = append(big, st)
				}
			}
		}
		s.mu.RUnlock()
		for _, st := range big {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			s.Split(ctx, st.table, st.start)
			cancel()
		}
	}
}

// Split divides the tablet of table that starts at start in two at the median
// row of its data. It reports whether a split happened.
//
// The tablet stops serving only while its memtable is flushed a second time.
// The split is committed by one write to METADATA: the new row for the left
// child. A tablet's start row is implied by the end row before it, so the
// existing row now describes the right child, with no second write needed to
// keep the two consistent (Section 5.2: the split is committed by recording
// information for the new tablet in METADATA). The children share the parent's
// SSTables until each rewrites its own with a major compaction.
func (s *Server) Split(ctx context.Context, table, start string) (bool, error) {
	if table == metadata.MetadataTable {
		return false, errors.New("tabletserver: METADATA tablets are not split by the server")
	}
	s.adminMu.Lock()
	defer s.adminMu.Unlock()
	st := s.find(table, start)
	if st == nil || st.start != start {
		return false, tablet.ErrWrongTablet
	}
	if err := st.t.MinorCompaction(); err != nil {
		return false, err
	}
	row, ok := st.t.SplitPoint()
	if !ok {
		return false, nil
	}

	// Take the parent out of service and make its last flush.
	s.remove(st)
	st.gate.Lock()
	st.retired = true
	err := st.t.MinorCompaction()
	m := st.t.Manifest()
	st.t.Close()
	st.gate.Unlock()
	parent := &pb.TabletRange{Table: table, StartRow: st.start, EndRow: st.end}
	if err != nil {
		s.assignLocked(ctx, parent)
		return false, err
	}

	// Commit. This one row is the split.
	left := metadata.Descriptor{
		Table: table, Start: st.start, End: row, Server: s.addr,
		SSTables: m.SSTables, Redo: m.Redo, NextFile: 1,
	}
	_, err = s.client.Mutate(ctx, metadata.MetadataTable, left.Key(), []tablet.Mutation{
		tablet.Set(metadata.FamilyTablet, metadata.QualMeta, left.EncodeMeta()),
		tablet.Set(metadata.FamilyLoc, metadata.QualServer, []byte(s.addr)),
	})
	if err != nil {
		s.assignLocked(ctx, parent) // nothing changed in METADATA; serve the parent again
		return false, fmt.Errorf("tabletserver: committing the split: %w", err)
	}
	// Tidy the existing row's recorded start; correctness does not depend on it.
	right := metadata.Descriptor{
		Table: table, Start: row, End: st.end, Server: s.addr,
		SSTables: m.SSTables, Redo: m.Redo, NextFile: m.NextFile,
	}
	s.client.Mutate(ctx, metadata.MetadataTable, right.Key(), []tablet.Mutation{
		tablet.Set(metadata.FamilyTablet, metadata.QualMeta, right.EncodeMeta()),
	})

	if h := s.hookAfterSplitCommit; h != nil {
		h()
	}

	// Serve both halves.
	for _, r := range []*pb.TabletRange{
		{Table: table, StartRow: st.start, EndRow: row},
		{Table: table, StartRow: row, EndRow: st.end},
	} {
		if err := s.assignLocked(ctx, r); err != nil {
			return true, fmt.Errorf("tabletserver: loading a child after the split: %w", err)
		}
	}
	go s.reportSplit(parent, left.Proto(), right.Proto())
	// Each child rewrites the parent's SSTables, keeping only its own rows, so the
	// parent's files can be collected.
	for _, r := range []string{st.start, row} {
		if child := s.find(table, r); child != nil {
			go child.t.MajorCompaction()
		}
	}
	return true, nil
}

// reportSplit tells the master about a split. It is a courtesy: the master also
// finds new tablets when it scans METADATA, so a lost report is harmless.
func (s *Server) reportSplit(parent *pb.TabletRange, left, right *pb.TabletMetadata) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	f, err := s.cfg.Lock.Get(ctx, metadata.MasterInfoPath)
	if err != nil {
		return
	}
	conn, err := grpc.NewClient(string(f.Data), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return
	}
	defer conn.Close()
	pb.NewMasterClient(conn).ReportSplit(ctx, &pb.ReportSplitRequest{Parent: parent, Left: left, Right: right})
}
