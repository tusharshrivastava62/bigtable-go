// Package cluster runs a whole Bigtable cluster inside one process: a lock
// service, some tablet servers, and a client. Tests, the demo and the benchmarks
// use it. Every component talks to the others the way it would across machines,
// over gRPC and through the lock service.
//
// Until the master exists (Stage 3c), a StaticAssigner stands in for it: it
// bootstraps METADATA, creates tables and places tablets. It follows the
// sequence the master follows: write a tablet's description to METADATA, ask a
// server to load it, then record the server in METADATA.
package cluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sort"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/tusharshrivastava62/bigtable-go/internal/client"
	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
	"github.com/tusharshrivastava62/bigtable-go/internal/lockservice"
	"github.com/tusharshrivastava62/bigtable-go/internal/master"
	"github.com/tusharshrivastava62/bigtable-go/internal/metadata"
	pb "github.com/tusharshrivastava62/bigtable-go/internal/proto"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
	"github.com/tusharshrivastava62/bigtable-go/internal/tabletserver"
)

// Options configures a Cluster.
type Options struct {
	// Dir is the shared data directory. Required.
	Dir string
	// Servers is how many tablet servers to start. Default 3.
	Servers int
	// LockNodes is the size of the lock service group: 1 for a single node,
	// 3 for Raft. Default 1.
	LockNodes int
	// LockOverGRPC reaches the lock service through its gRPC front, as separate
	// processes would, instead of in-process.
	LockOverGRPC bool
	// LockDir, with LockNodes above 1, runs the lock service as separate Raft
	// replicas over loopback TCP with their logs on disk under this directory
	// (each commit waits for an fsync), instead of in memory.
	LockDir    string
	SessionTTL time.Duration
	// Masters is how many masters to start; one becomes active and the others
	// wait. Default 1.
	Masters int
	// NoMaster starts no master. The harness then bootstraps METADATA and places
	// tablets itself, which tests of the tablet server and client use to control
	// exactly where tablets are.
	NoMaster bool
	// WrapFS, if set, wraps the shared file system before any server or master
	// uses it, which is how tests inject disk faults.
	WrapFS func(gfs.FS) gfs.FS
	// Client adjusts the options of the cluster's own client.
	Client func(*client.Options)
	// Server and Master adjust each tablet server's and master's configuration.
	Server func(*tabletserver.Config)
	Master func(*master.Config)
}

// FamilySpec declares a column family and its garbage-collection policy.
type FamilySpec struct {
	Name        string
	MaxVersions int
	MaxAge      time.Duration
}

// Cluster is a running cluster.
type Cluster struct {
	opts    Options
	FS      gfs.FS
	Lock    lockservice.Store // what servers and clients use
	Client  *client.Client
	Servers []*tabletserver.Server
	Masters []*master.Master

	local    *lockservice.LocalStore
	raft     *lockservice.InmemCluster
	durable  *lockservice.DurableCluster
	grpcSrvs []*grpc.Server

	mu      sync.Mutex
	conns   map[string]*grpc.ClientConn
	nextSrv int
}

// Start brings up the lock service and the tablet servers.
func Start(ctx context.Context, opts Options) (*Cluster, error) {
	if opts.Dir == "" {
		return nil, errors.New("cluster: Dir is required")
	}
	if opts.Servers <= 0 {
		opts.Servers = 3
	}
	if opts.LockNodes <= 0 {
		opts.LockNodes = 1
	}
	if opts.SessionTTL <= 0 {
		opts.SessionTTL = 2 * time.Second
	}
	fs, err := gfs.NewLocal(opts.Dir)
	if err != nil {
		return nil, err
	}
	var shared gfs.FS = fs
	if opts.WrapFS != nil {
		shared = opts.WrapFS(fs)
	}
	c := &Cluster{opts: opts, FS: shared, conns: map[string]*grpc.ClientConn{}}
	if err := c.startLock(); err != nil {
		c.Close()
		return nil, err
	}
	for i := 0; i < opts.Servers; i++ {
		if _, err := c.StartServer(ctx, nil); err != nil {
			c.Close()
			return nil, err
		}
	}
	copts := client.Options{}
	if opts.Client != nil {
		opts.Client(&copts)
	}
	c.Client = client.New(c.Lock, copts)
	if !opts.NoMaster {
		n := opts.Masters
		if n <= 0 {
			n = 1
		}
		for i := 0; i < n; i++ {
			if _, err := c.StartMaster(ctx, nil); err != nil {
				c.Close()
				return nil, err
			}
		}
		// Wait for one to finish its startup protocol.
		if err := c.WaitMaster(ctx); err != nil {
			c.Close()
			return nil, err
		}
	}
	return c, nil
}

// StartMaster starts another master.
func (c *Cluster) StartMaster(ctx context.Context, mod func(*master.Config)) (*master.Master, error) {
	cfg := master.Config{
		FS: c.FS, Lock: c.Lock, SessionTTL: c.opts.SessionTTL,
		ReconcileInterval: 50 * time.Millisecond, ScanInterval: 200 * time.Millisecond,
	}
	if c.opts.Master != nil {
		c.opts.Master(&cfg)
	}
	if mod != nil {
		mod(&cfg)
	}
	m, err := master.New(cfg)
	if err != nil {
		return nil, err
	}
	if err := m.Start(ctx); err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.Masters = append(c.Masters, m)
	c.mu.Unlock()
	return m, nil
}

// ActiveMaster returns the master that currently holds the master lock, if any.
func (c *Cluster) ActiveMaster() *master.Master {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, m := range c.Masters {
		if m.Active() {
			return m
		}
	}
	return nil
}

// WaitMaster waits until some master is active.
func (c *Cluster) WaitMaster(ctx context.Context) error {
	for {
		if c.ActiveMaster() != nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("cluster: no master became active: %w", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (c *Cluster) startLock() error {
	var backends []lockservice.Store
	if c.opts.LockNodes == 1 {
		c.local = lockservice.NewLocalStore(lockservice.LocalOptions{})
		backends = []lockservice.Store{c.local}
	} else if c.opts.LockDir != "" {
		dc, err := lockservice.NewDurableCluster(c.opts.LockDir, c.opts.LockNodes)
		if err != nil {
			return err
		}
		c.durable = dc
		c.Lock = dc.Client()
		return nil
	} else {
		rc, err := lockservice.NewInmemCluster(c.opts.LockNodes, lockservice.ClusterOptions{})
		if err != nil {
			return err
		}
		c.raft = rc
		if _, err := rc.WaitLeader(10 * time.Second); err != nil {
			return err
		}
		for i := 0; i < c.opts.LockNodes; i++ {
			backends = append(backends, rc.Node(i))
		}
	}
	if !c.opts.LockOverGRPC {
		if c.raft != nil {
			c.Lock = c.raft.Client()
		} else {
			c.Lock = c.local
		}
		return nil
	}
	var addrs []string
	for _, b := range backends {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return err
		}
		srv := grpc.NewServer()
		lockservice.RegisterGRPC(srv, b)
		go srv.Serve(l)
		c.grpcSrvs = append(c.grpcSrvs, srv)
		addrs = append(addrs, l.Addr().String())
	}
	remote, err := lockservice.NewRemoteStore(addrs)
	if err != nil {
		return err
	}
	c.Lock = remote
	return nil
}

// StartServer starts one more tablet server.
func (c *Cluster) StartServer(ctx context.Context, mod func(*tabletserver.Config)) (*tabletserver.Server, error) {
	cfg := tabletserver.Config{FS: c.FS, Lock: c.Lock, SessionTTL: c.opts.SessionTTL}
	if c.opts.Server != nil {
		c.opts.Server(&cfg)
	}
	if mod != nil {
		mod(&cfg)
	}
	s, err := tabletserver.New(cfg)
	if err != nil {
		return nil, err
	}
	if err := s.Start(ctx); err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.Servers = append(c.Servers, s)
	c.mu.Unlock()
	return s, nil
}

// Close tears the cluster down quickly: tablet servers are stopped without
// flushing, as the data directory is about to be thrown away. Use Shutdown for a
// clean stop.
func (c *Cluster) Close() { c.teardown(func(s *tabletserver.Server) { s.Crash() }) }

// Shutdown stops the cluster cleanly. A server flushes a tablet by writing its
// new SSTable list to METADATA, which is itself served by some of the servers,
// so the cluster is stopped in two steps: every server flushes its ordinary
// tablets while METADATA is fully available, then the servers stop, those
// holding no METADATA tablet first and the one holding the root last.
func (c *Cluster) Shutdown(ctx context.Context) {
	// First every server flushes its ordinary tablets, while the servers that
	// hold METADATA are all still up to record the result.
	c.mu.Lock()
	servers := append([]*tabletserver.Server(nil), c.Servers...)
	c.mu.Unlock()
	for _, s := range servers {
		s.FlushTablets()
	}
	c.teardown(func(s *tabletserver.Server) { s.Stop(ctx) })
}

func (c *Cluster) teardown(stop func(*tabletserver.Server)) {
	if c.Client != nil {
		c.Client.Close()
	}
	c.mu.Lock()
	masters := append([]*master.Master(nil), c.Masters...)
	c.mu.Unlock()
	for _, m := range masters {
		m.Crash()
	}
	c.mu.Lock()
	servers := append([]*tabletserver.Server(nil), c.Servers...)
	for _, conn := range c.conns {
		conn.Close()
	}
	c.mu.Unlock()
	weight := func(s *tabletserver.Server) int {
		w := 0
		for _, ti := range s.Tablets() {
			if ti.Table == metadata.MetadataTable {
				w++
				if ti.Start == "" {
					w += 10
				}
			}
		}
		return w
	}
	sort.SliceStable(servers, func(i, j int) bool { return weight(servers[i]) < weight(servers[j]) })
	for _, s := range servers {
		stop(s)
	}
	if r, ok := c.Lock.(*lockservice.FailoverStore); ok {
		r.Close()
	}
	for _, srv := range c.grpcSrvs {
		srv.Stop()
	}
	if c.durable != nil {
		c.durable.Close()
	}
	if c.raft != nil {
		c.raft.Close()
	}
	if c.local != nil {
		c.local.Close()
	}
}

// LockCluster returns the Raft group behind the lock service, if there is one.
func (c *Cluster) LockCluster() *lockservice.InmemCluster { return c.raft }

// ---- static assignment -------------------------------------------------------------

func (c *Cluster) admin(addr string) (pb.TabletServerClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	conn, ok := c.conns[addr]
	if !ok {
		var err error
		conn, err = grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		c.conns[addr] = conn
	}
	return pb.NewTabletServerClient(conn), nil
}

func (c *Cluster) pick() *tabletserver.Server {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.Servers[c.nextSrv%len(c.Servers)]
	c.nextSrv++
	return s
}

// Assign asks server to load the tablet described by d. An optional master token
// is sent as the fencing token; without one the request is unchecked, as the
// static assigner's always are.
func (c *Cluster) Assign(ctx context.Context, server string, d metadata.Descriptor, token ...uint64) error {
	tc, err := c.admin(server)
	if err != nil {
		return err
	}
	req := &pb.TabletAssignRequest{Tablet: d.Proto()}
	if len(token) > 0 {
		req.MasterToken = token[0]
	}
	_, err = tc.TabletAssign(ctx, req)
	return err
}

// NewClient returns a fresh client library with a cold location cache.
func NewClient(c *Cluster) *client.Client { return client.New(c.Lock, client.Options{}) }

// SetLocation records in METADATA which server serves a tablet.
func (c *Cluster) SetLocation(ctx context.Context, d metadata.Descriptor, server string) error {
	_, err := c.Client.Mutate(ctx, metadata.MetadataTable, d.Key(), []tablet.Mutation{
		tablet.Set(metadata.FamilyLoc, metadata.QualServer, []byte(server)),
	})
	return err
}

func (c *Cluster) writeDescriptor(ctx context.Context, d metadata.Descriptor) error {
	_, err := c.Client.Mutate(ctx, metadata.MetadataTable, d.Key(), []tablet.Mutation{
		tablet.Set(metadata.FamilyTablet, metadata.QualMeta, d.EncodeMeta()),
	})
	return err
}

// bootstrapped reports whether the root tablet already has a location.
func (c *Cluster) bootstrapped(ctx context.Context) (bool, error) {
	_, err := c.Lock.Get(ctx, metadata.RootPath)
	if errors.Is(err, lockservice.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// Bootstrap creates the root tablet and one more METADATA tablet. It writes the
// first rows of METADATA straight to the root server, because nothing can locate
// the root tablet until its location is published.
func (c *Cluster) Bootstrap(ctx context.Context) error {
	if done, err := c.bootstrapped(ctx); err != nil || done {
		return err
	}
	rootSrv, metaSrv := c.pick(), c.pick()
	root := metadata.Descriptor{Table: metadata.MetadataTable, Start: "", End: metadata.RootTabletEnd, Server: rootSrv.Addr()}
	meta := metadata.Descriptor{Table: metadata.MetadataTable, Start: metadata.RootTabletEnd, End: "", Server: metaSrv.Addr()}

	if err := c.Assign(ctx, rootSrv.Addr(), root); err != nil {
		return fmt.Errorf("cluster: assigning the root tablet: %w", err)
	}
	tc, err := c.admin(rootSrv.Addr())
	if err != nil {
		return err
	}
	for _, d := range []metadata.Descriptor{root, meta} {
		muts := []*pb.Mutation{
			{Op: &pb.Mutation_SetCell{SetCell: &pb.SetCell{Family: metadata.FamilyTablet, Qualifier: metadata.QualMeta, Value: d.EncodeMeta()}}},
			{Op: &pb.Mutation_SetCell{SetCell: &pb.SetCell{Family: metadata.FamilyLoc, Qualifier: metadata.QualServer, Value: []byte(d.Server)}}},
		}
		if _, err := tc.Mutate(ctx, &pb.MutateRequest{Table: metadata.MetadataTable, Row: d.Key(), Mutations: muts}); err != nil {
			return fmt.Errorf("cluster: writing the root tablet's rows: %w", err)
		}
	}
	// Publishing the root location is what makes the hierarchy reachable.
	if _, err := c.Lock.Put(ctx, metadata.RootPath, []byte(rootSrv.Addr()), lockservice.PutOptions{}); err != nil {
		return err
	}
	if err := c.Assign(ctx, metaSrv.Addr(), meta); err != nil {
		return fmt.Errorf("cluster: assigning a METADATA tablet: %w", err)
	}
	return nil
}

// CreateTable declares a table with the given column families and splits it into
// tablets at the given rows, spreading them over the servers.
func (c *Cluster) CreateTable(ctx context.Context, name string, families []FamilySpec, splits []string) error {
	if err := metadata.ValidateTableName(name); err != nil {
		return err
	}
	if !c.opts.NoMaster {
		return c.createViaMaster(ctx, name, families, splits)
	}
	if err := c.Bootstrap(ctx); err != nil {
		return err
	}
	schema := &pb.TableSchema{}
	for _, f := range families {
		schema.Families = append(schema.Families, &pb.ColumnFamilySpec{
			Name: f.Name, MaxVersions: int32(f.MaxVersions), MaxAgeMicros: f.MaxAge.Microseconds(),
		})
	}
	raw, _ := proto.Marshal(schema)
	if _, err := c.Lock.Put(ctx, metadata.TablesDir+"/"+name, raw, lockservice.PutOptions{MustNotExist: true}); err != nil {
		return fmt.Errorf("cluster: creating table %q: %w", name, err)
	}

	bounds := append(append([]string(nil), splits...), "")
	start := ""
	for _, end := range bounds {
		d := metadata.Descriptor{Table: name, Start: start, End: end, NextFile: 1}
		if err := c.writeDescriptor(ctx, d); err != nil {
			return err
		}
		srv := c.pick()
		if err := c.Assign(ctx, srv.Addr(), d); err != nil {
			return fmt.Errorf("cluster: assigning tablet [%q,%q): %w", start, end, err)
		}
		if err := c.SetLocation(ctx, d, srv.Addr()); err != nil {
			return err
		}
		start = end
	}
	return nil
}

func (c *Cluster) createViaMaster(ctx context.Context, name string, families []FamilySpec, splits []string) error {
	req := &pb.CreateTableRequest{Table: name, SplitRows: splits}
	for _, f := range families {
		req.Families = append(req.Families, &pb.ColumnFamilySpec{
			Name: f.Name, MaxVersions: int32(f.MaxVersions), MaxAgeMicros: f.MaxAge.Microseconds(),
		})
	}
	var last error
	for attempt := 0; attempt < 100; attempt++ {
		mc, closeConn, err := master.Connect(ctx, c.Lock)
		if err == nil {
			_, err = mc.CreateTable(ctx, req)
			closeConn()
			if err == nil {
				return nil
			}
			if status.Code(err) != codes.Unavailable {
				return err
			}
		}
		last = err
		select {
		case <-ctx.Done():
			return fmt.Errorf("cluster: creating table %q: %w", name, last)
		case <-time.After(50 * time.Millisecond):
		}
	}
	return last
}

// MoveTablet moves a tablet to another server the way the master does for a
// graceful migration (Section 6): the old server compacts, stops serving and
// compacts again, then the new server loads it.
func (c *Cluster) MoveTablet(ctx context.Context, table, start, end string, to *tabletserver.Server) error {
	if m := c.ActiveMaster(); m != nil {
		return m.MoveTablet(ctx, table, start, end, to.ID())
	}
	var from *tabletserver.Server
	for _, s := range c.Servers {
		for _, ti := range s.Tablets() {
			if ti.Table == table && ti.Start == start && ti.End == end {
				from = s
			}
		}
	}
	if from == nil {
		return fmt.Errorf("cluster: no server has tablet %q [%q,%q)", table, start, end)
	}
	tc, err := c.admin(from.Addr())
	if err != nil {
		return err
	}
	resp, err := tc.TabletUnassign(ctx, &pb.TabletUnassignRequest{Range: &pb.TabletRange{Table: table, StartRow: start, EndRow: end}})
	if err != nil {
		return err
	}
	d := metadata.FromProto(resp.Tablet)
	if err := c.Assign(ctx, to.Addr(), d); err != nil {
		return err
	}
	if table == metadata.MetadataTable && start == "" {
		// The root tablet's location lives in the lock service.
		_, err = c.Lock.Put(ctx, metadata.RootPath, []byte(to.Addr()), lockservice.PutOptions{})
		if err != nil {
			return err
		}
	}
	return c.SetLocation(ctx, d, to.Addr())
}
