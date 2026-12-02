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
	SSTable       sstable.WriterOptions
	Policy        tablet.Policy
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
	cfg    Config
	id     string
	addr   string
	log    *commitlog.Log
	client *client.Client
	sess   *lockservice.Session
	grpc   *grpc.Server
	lis    net.Listener

	mu      sync.RWMutex
	tablets map[string][]*served // by table, sorted by start row
	schemas map[string]map[string]tablet.FamilyPolicy

	// Test hooks; see export_test.go.
	hookBeforeMutate func(row string)
	hookBeforeClose  func()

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
	return &Server{
		cfg: cfg, tablets: map[string][]*served{}, schemas: map[string]map[string]tablet.FamilyPolicy{},
		lost: make(chan struct{}),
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

	s.grpc = grpc.NewServer()
	pb.RegisterTabletServerServer(s.grpc, &rpc{s: s})
	s.serving.Store(true)
	s.wg.Add(2)
	go func() { defer s.wg.Done(); s.grpc.Serve(lis) }()
	go s.watchLease()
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
	s.serving.Store(false)
	s.cutOff(false)
	close(s.lost) // after the tablets are gone, so Lost means nothing is served
}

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
			s.tablets[st.table] = append(ts[:i:i], ts[i+1:]...)
			return
		}
	}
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

func tabletDir(table, end string) string {
	e := "max"
	if end != "" {
		e = hex.EncodeToString([]byte(end))
	}
	return fmt.Sprintf("tablets/%s/%s", table, e)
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
		FS: s.cfg.FS, Dir: tabletDir(r.Table, r.EndRow), Store: store, Log: s.log,
		Families: fams, MemtableBytes: s.cfg.MemtableBytes, SSTable: s.cfg.SSTable,
		Policy: s.cfg.Policy, AutoCompact: !s.cfg.NoAutoCompact,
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
		SSTables: m.SSTables, RedoSeq: m.RedoSeq, NextFile: m.NextFile,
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
		SSTables: d.SSTables, RedoSeq: d.RedoSeq, NextFile: next,
	}, true, nil
}

func (m *metaStore) Save(man tablet.Manifest) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	d := metadata.Descriptor{
		Table: m.table, Start: m.start, End: m.end,
		SSTables: man.SSTables, RedoSeq: man.RedoSeq, NextFile: man.NextFile,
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
	ts, err := st.t.Mutate(req.Row, muts)
	if err != nil {
		return nil, wire.ToStatus(err)
	}
	if err := r.s.ok(); err != nil {
		return nil, wire.ToStatus(err)
	}
	return &pb.MutateResponse{CommitTimestampMicros: ts}, nil
}

const scanBatch = 512

func (r *rpc) ScanRange(req *pb.ScanRangeRequest, stream pb.TabletServer_ScanRangeServer) error {
	st, err := r.enter(req.Table, req.StartRow)
	if err != nil {
		return err
	}
	defer st.gate.RUnlock()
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

func (r *rpc) TabletAssign(ctx context.Context, req *pb.TabletAssignRequest) (*pb.TabletAssignResponse, error) {
	rg := req.GetTablet().GetRange()
	if rg == nil {
		return nil, status.Error(codes.InvalidArgument, "tablet range required")
	}
	if err := r.s.assign(ctx, rg); err != nil {
		return nil, wire.ToStatus(err)
	}
	return &pb.TabletAssignResponse{}, nil
}

func (r *rpc) TabletUnassign(ctx context.Context, req *pb.TabletUnassignRequest) (*pb.TabletUnassignResponse, error) {
	if req.Range == nil {
		return nil, status.Error(codes.InvalidArgument, "tablet range required")
	}
	md, err := r.s.unassign(ctx, req.Range)
	if err != nil {
		return nil, wire.ToStatus(err)
	}
	return &pb.TabletUnassignResponse{Tablet: md}, nil
}
