package lockservice

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
)

// RaftNode is one replica of the lock service, replicated with Raft. This is
// where bigtable-go departs from the paper: Bigtable relies on Chubby, a
// separate Paxos-replicated service (Section 4), and here the same duties are
// served by a state machine embedded in the Bigtable processes themselves.
//
// Only the leader serves requests; a follower returns *NotLeaderError naming
// the leader. A command that fails with a leadership error may or may not have
// been committed, so callers must treat retries as possibly repeating it. The
// operations are designed for that: TryLock and KeepAlive are idempotent, Put
// can be made conditional, and an extra OpenSession only leaves a session that
// expires on its own.
type RaftNode struct {
	*service
	e *raftEngine
}

// NodeConfig configures a RaftNode.
type NodeConfig struct {
	ID string
	// Addr is the address other nodes use to reach this one.
	Addr raft.ServerAddress
	// BindAddr is the TCP address to listen on when Transport is nil.
	BindAddr string
	// DataDir holds the Raft log and snapshots. Empty keeps everything in
	// memory, which is what tests use.
	DataDir   string
	Transport raft.Transport

	// Explicit stores override DataDir; tests use them to restart a node over
	// the same state.
	LogStore      raft.LogStore
	StableStore   raft.StableStore
	SnapshotStore raft.SnapshotStore

	// Bootstrap is the initial cluster. It is applied only when the node has
	// no existing state.
	Bootstrap []raft.Server

	HeartbeatTimeout   time.Duration
	ElectionTimeout    time.Duration
	LeaderLeaseTimeout time.Duration
	CommitTimeout      time.Duration
	SnapshotThreshold  uint64
	SnapshotInterval   time.Duration
	// TrailingLogs is how many log entries are kept after a snapshot. A
	// follower further behind than that receives a snapshot instead.
	TrailingLogs uint64

	Clock Clock
	// ExpireInterval is how often the leader checks leases. Default 50ms.
	ExpireInterval time.Duration
	Logger         hclog.Logger
}

type fsm struct {
	st *state
	h  *hub
}

func (f *fsm) Apply(l *raft.Log) interface{} {
	var c Command
	if err := json.Unmarshal(l.Data, &c); err != nil {
		return Result{Code: "bad_command"}
	}
	res, ev := f.st.apply(c, l.Index)
	f.h.publish(ev)
	return res
}

type fsmSnapshot struct{ data []byte }

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s.data); err != nil {
		sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *fsmSnapshot) Release() {}

func (f *fsm) Snapshot() (raft.FSMSnapshot, error) {
	b, err := f.st.snapshot()
	if err != nil {
		return nil, err
	}
	return &fsmSnapshot{data: b}, nil
}

func (f *fsm) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	b, err := io.ReadAll(rc)
	if err != nil {
		return err
	}
	if err := f.st.restore(b); err != nil {
		return err
	}
	f.h.closeAll() // watchers may have missed everything in the snapshot
	return nil
}

type raftEngine struct {
	id    string
	r     *raft.Raft
	fsm   *fsm
	clock Clock
	addr  raft.ServerAddress

	expireInterval time.Duration
	offset         atomic.Int64
	lastStamp      atomic.Int64

	mu     sync.Mutex
	ready  chan struct{} // closed once this leadership term is set up; nil when not leader
	cancel context.CancelFunc

	notify  chan bool
	stop    chan struct{}
	wg      sync.WaitGroup
	once    sync.Once
	closers []io.Closer
}

// NewRaftNode starts a replica.
func NewRaftNode(cfg NodeConfig) (*RaftNode, error) {
	if cfg.ID == "" {
		return nil, errors.New("lockservice: node ID required")
	}
	if cfg.Clock == nil {
		cfg.Clock = newMonoClock()
	}
	if cfg.ExpireInterval <= 0 {
		cfg.ExpireInterval = 50 * time.Millisecond
	}
	if cfg.Logger == nil {
		cfg.Logger = hclog.NewNullLogger()
	}

	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(cfg.ID)
	rc.Logger = cfg.Logger
	if cfg.HeartbeatTimeout > 0 {
		rc.HeartbeatTimeout = cfg.HeartbeatTimeout
	}
	if cfg.ElectionTimeout > 0 {
		rc.ElectionTimeout = cfg.ElectionTimeout
	}
	if cfg.LeaderLeaseTimeout > 0 {
		rc.LeaderLeaseTimeout = cfg.LeaderLeaseTimeout
	}
	if cfg.CommitTimeout > 0 {
		rc.CommitTimeout = cfg.CommitTimeout
	}
	if cfg.SnapshotThreshold > 0 {
		rc.SnapshotThreshold = cfg.SnapshotThreshold
	}
	if cfg.SnapshotInterval > 0 {
		rc.SnapshotInterval = cfg.SnapshotInterval
	}
	if cfg.TrailingLogs > 0 {
		rc.TrailingLogs = cfg.TrailingLogs
	}
	notify := make(chan bool, 64)
	rc.NotifyCh = notify

	var closers []io.Closer
	logs, stable, snaps := cfg.LogStore, cfg.StableStore, cfg.SnapshotStore
	switch {
	case logs != nil && stable != nil && snaps != nil:
	case cfg.DataDir != "":
		bolt, err := raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft.db"))
		if err != nil {
			return nil, err
		}
		closers = append(closers, bolt)
		logs, stable = bolt, bolt
		if snaps, err = raft.NewFileSnapshotStore(cfg.DataDir, 2, io.Discard); err != nil {
			bolt.Close()
			return nil, err
		}
	default:
		mem := raft.NewInmemStore()
		logs, stable, snaps = mem, mem, raft.NewInmemSnapshotStore()
	}

	trans := cfg.Transport
	if trans == nil {
		adv, err := net.ResolveTCPAddr("tcp", string(cfg.Addr))
		if err != nil {
			return nil, err
		}
		if trans, err = raft.NewTCPTransport(cfg.BindAddr, adv, 3, 10*time.Second, io.Discard); err != nil {
			return nil, err
		}
	}

	existing, err := raft.HasExistingState(logs, stable, snaps)
	if err != nil {
		return nil, err
	}
	f := &fsm{st: newState(), h: newHub()}
	r, err := raft.NewRaft(rc, f, logs, stable, snaps, trans)
	if err != nil {
		return nil, err
	}
	if !existing && len(cfg.Bootstrap) > 0 {
		if err := r.BootstrapCluster(raft.Configuration{Servers: cfg.Bootstrap}).Error(); err != nil {
			r.Shutdown()
			return nil, err
		}
	}

	e := &raftEngine{
		id: cfg.ID, r: r, fsm: f, clock: cfg.Clock, addr: cfg.Addr, expireInterval: cfg.ExpireInterval,
		notify: notify, stop: make(chan struct{}), closers: closers,
	}
	e.wg.Add(1)
	go e.leadershipLoop()
	return &RaftNode{service: &service{eng: e}, e: e}, nil
}

// stamp returns the logical timestamp for a command. After a leader change it
// continues from where the previous leader's clock stopped, so the logical
// clock keeps advancing at the real rate even if this node's clock is behind.
func (e *raftEngine) stamp() int64 {
	ts := e.clock.Now().UnixNano() + e.offset.Load()
	for {
		last := e.lastStamp.Load()
		if ts < last {
			ts = last
		}
		if e.lastStamp.CompareAndSwap(last, ts) {
			return ts
		}
	}
}

func (e *raftEngine) notLeader() error {
	return &NotLeaderError{Leader: string(e.r.Leader())}
}

func (e *raftEngine) isStopped() bool {
	select {
	case <-e.stop:
		return true
	default:
		return false
	}
}

func (e *raftEngine) leadershipLoop() {
	defer e.wg.Done()
	for {
		select {
		case <-e.stop:
			return
		case leader := <-e.notify:
			if leader {
				e.gainLeadership()
			} else {
				e.loseLeadership()
			}
		}
	}
}

// gainLeadership prepares a new leader to serve. It first commits a barrier, so
// every entry the previous leader acknowledged has been applied here and reads
// reflect it. It then continues the logical clock and commits a takeover that
// extends every lease, so time spent electing a leader does not count against
// sessions that could not have renewed.
func (e *raftEngine) gainLeadership() {
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{})
	e.mu.Lock()
	if e.cancel != nil {
		e.cancel()
	}
	e.cancel, e.ready = cancel, nil
	e.mu.Unlock()

	if err := e.r.Barrier(5 * time.Second).Error(); err != nil {
		return
	}
	if off := e.fsm.st.logicalClock() - e.clock.Now().UnixNano(); off > 0 {
		e.offset.Store(off)
	} else {
		e.offset.Store(0)
	}
	if _, err := e.rawPropose(ctx, Command{Type: CmdTakeover}); err != nil {
		return
	}
	e.mu.Lock()
	e.ready = ready
	e.mu.Unlock()
	close(ready)

	e.wg.Add(1)
	go e.expirer(ctx)
}

func (e *raftEngine) loseLeadership() {
	e.mu.Lock()
	if e.cancel != nil {
		e.cancel()
		e.cancel = nil
	}
	e.ready = nil
	e.mu.Unlock()
	e.fsm.h.closeAll()
}

func (e *raftEngine) expirer(ctx context.Context) {
	defer e.wg.Done()
	t := time.NewTicker(e.expireInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.stop:
			return
		case <-t.C:
			expireDue(ctx, e, e.fsm.st, e.stamp())
		}
	}
}

// waitReady blocks until this node is a leader that has finished taking over.
func (e *raftEngine) waitReady(ctx context.Context) error {
	for {
		if e.isStopped() {
			return ErrClosed
		}
		if e.r.State() != raft.Leader {
			return e.notLeader()
		}
		e.mu.Lock()
		ready := e.ready
		e.mu.Unlock()
		if ready != nil {
			select {
			case <-ready:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Millisecond):
			}
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}

func (e *raftEngine) mapErr(err error) error {
	switch {
	case errors.Is(err, raft.ErrNotLeader), errors.Is(err, raft.ErrLeadershipLost),
		errors.Is(err, raft.ErrLeadershipTransferInProgress):
		return e.notLeader()
	case errors.Is(err, raft.ErrRaftShutdown):
		return ErrClosed
	case errors.Is(err, raft.ErrEnqueueTimeout):
		return fmt.Errorf("lockservice: %w", context.DeadlineExceeded)
	}
	return err
}

func (e *raftEngine) rawPropose(ctx context.Context, c Command) (Result, error) {
	c.Now = e.stamp()
	data, err := json.Marshal(c)
	if err != nil {
		return Result{}, err
	}
	timeout := 5 * time.Second
	if dl, ok := ctx.Deadline(); ok {
		timeout = time.Until(dl)
		if timeout <= 0 {
			return Result{}, context.DeadlineExceeded
		}
	}
	f := e.r.Apply(data, timeout)
	done := make(chan error, 1)
	go func() { done <- f.Error() }()
	select {
	case err := <-done:
		if err != nil {
			return Result{}, e.mapErr(err)
		}
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}
	res, ok := f.Response().(Result)
	if !ok {
		return Result{}, errors.New("lockservice: unexpected apply response")
	}
	return res, nil
}

func (e *raftEngine) propose(ctx context.Context, c Command) (Result, error) {
	if err := e.waitReady(ctx); err != nil {
		return Result{}, err
	}
	return e.rawPropose(ctx, c)
}

// read confirms with a quorum that this node is still the leader before
// returning its state, which is what makes reads linearizable: a deposed
// leader that has not noticed yet cannot serve a stale value.
func (e *raftEngine) read(ctx context.Context) (*state, error) {
	if err := e.waitReady(ctx); err != nil {
		return nil, err
	}
	done := make(chan error, 1)
	go func() { done <- e.r.VerifyLeader().Error() }()
	select {
	case err := <-done:
		if err != nil {
			return nil, e.mapErr(err)
		}
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return e.fsm.st, nil
}

func (e *raftEngine) watch(ctx context.Context, path string) (<-chan Event, error) {
	if err := e.waitReady(ctx); err != nil {
		return nil, err
	}
	return e.fsm.h.add(ctx, path), nil
}

// ID returns the node's Raft server ID.
func (n *RaftNode) ID() string { return n.e.id }

// Addr returns the node's address.
func (n *RaftNode) Addr() string { return string(n.e.addr) }

// IsLeader reports whether the node is the leader and ready to serve.
func (n *RaftNode) IsLeader() bool {
	if n.e.r.State() != raft.Leader {
		return false
	}
	n.e.mu.Lock()
	defer n.e.mu.Unlock()
	if n.e.ready == nil {
		return false
	}
	select {
	case <-n.e.ready:
		return true
	default:
		return false
	}
}

// Leader returns the address of the current leader, if known.
func (n *RaftNode) Leader() string { return string(n.e.r.Leader()) }

// Raft exposes the underlying Raft instance for membership changes.
func (n *RaftNode) Raft() *raft.Raft { return n.e.r }

// Stats returns Raft's own statistics.
func (n *RaftNode) Stats() map[string]string { return n.e.r.Stats() }

// Close shuts the node down.
func (n *RaftNode) Close() error {
	e := n.e
	e.once.Do(func() {
		close(e.stop)
		e.mu.Lock()
		if e.cancel != nil {
			e.cancel()
		}
		e.mu.Unlock()
		e.r.Shutdown().Error()
		e.wg.Wait()
		e.fsm.h.closeAll()
		for _, c := range e.closers {
			c.Close()
		}
	})
	return nil
}
