package lockservice

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/hashicorp/raft"
)

// InmemCluster runs a Raft group inside one process over in-memory transports.
// It is how the rest of bigtable-go gets a lock service in tests and in the
// single-binary demo, and it can inject the faults later stages need:
// partitioning a node from its peers, stopping a node, and restarting it over
// the same stored state.
type InmemCluster struct {
	opts ClusterOptions

	mu     sync.Mutex
	nodes  []*RaftNode
	trans  []*raft.InmemTransport
	addrs  []raft.ServerAddress
	stores []nodeStores
	down   []bool
	cut    []bool
}

type nodeStores struct {
	log    *raft.InmemStore
	snaps  *raft.InmemSnapshotStore
	config NodeConfig
}

// ClusterOptions tunes an in-memory cluster. Zero values give timeouts short
// enough for tests.
type ClusterOptions struct {
	Heartbeat         time.Duration
	Election          time.Duration
	LeaderLease       time.Duration
	SnapshotThreshold uint64
	SnapshotInterval  time.Duration
	TrailingLogs      uint64
	ExpireInterval    time.Duration
	Clock             Clock
}

func (o *ClusterOptions) fill() {
	if o.Heartbeat == 0 {
		o.Heartbeat = 50 * time.Millisecond
	}
	if o.Election == 0 {
		o.Election = 50 * time.Millisecond
	}
	if o.LeaderLease == 0 {
		o.LeaderLease = 50 * time.Millisecond
	}
	if o.ExpireInterval == 0 {
		o.ExpireInterval = 20 * time.Millisecond
	}
}

// NewInmemCluster starts n nodes and bootstraps them as one group.
func NewInmemCluster(n int, opts ClusterOptions) (*InmemCluster, error) {
	opts.fill()
	c := &InmemCluster{opts: opts}
	var servers []raft.Server
	for i := 0; i < n; i++ {
		addr, t := raft.NewInmemTransport(raft.ServerAddress(fmt.Sprintf("node%d", i)))
		c.trans = append(c.trans, t)
		c.addrs = append(c.addrs, addr)
		servers = append(servers, raft.Server{ID: raft.ServerID(fmt.Sprintf("n%d", i)), Address: addr})
	}
	for i := 0; i < n; i++ {
		c.stores = append(c.stores, nodeStores{log: raft.NewInmemStore(), snaps: raft.NewInmemSnapshotStore()})
		c.down = append(c.down, false)
		c.cut = append(c.cut, false)
	}
	c.nodes = make([]*RaftNode, n)
	c.connectAll()
	for i := 0; i < n; i++ {
		node, err := c.startNode(i, servers)
		if err != nil {
			c.Close()
			return nil, err
		}
		c.nodes[i] = node
	}
	return c, nil
}

func (c *InmemCluster) startNode(i int, bootstrap []raft.Server) (*RaftNode, error) {
	return NewRaftNode(NodeConfig{
		ID: fmt.Sprintf("n%d", i), Addr: c.addrs[i], Transport: c.trans[i],
		LogStore: c.stores[i].log, StableStore: c.stores[i].log, SnapshotStore: c.stores[i].snaps,
		Bootstrap:        bootstrap,
		HeartbeatTimeout: c.opts.Heartbeat, ElectionTimeout: c.opts.Election, LeaderLeaseTimeout: c.opts.LeaderLease,
		CommitTimeout: 5 * time.Millisecond, SnapshotThreshold: c.opts.SnapshotThreshold,
		SnapshotInterval: c.opts.SnapshotInterval, TrailingLogs: c.opts.TrailingLogs,
		Clock: c.opts.Clock, ExpireInterval: c.opts.ExpireInterval,
	})
}

// connectAll wires every live, uncut transport to every other one.
func (c *InmemCluster) connectAll() {
	for i, ti := range c.trans {
		for j, tj := range c.trans {
			if i == j {
				continue
			}
			if c.down[i] || c.down[j] || c.cut[i] || c.cut[j] {
				ti.Disconnect(c.addrs[j])
			} else {
				ti.Connect(c.addrs[j], tj)
			}
		}
	}
}

// Nodes returns the nodes that are currently running.
func (c *InmemCluster) Nodes() []*RaftNode {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*RaftNode
	for i, n := range c.nodes {
		if !c.down[i] {
			out = append(out, n)
		}
	}
	return out
}

// Node returns node i whether or not it is running.
func (c *InmemCluster) Node(i int) *RaftNode {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[i]
}

// Client returns a client that follows the leader.
func (c *InmemCluster) Client() *ClusterClient { return NewClusterClient(c.Nodes) }

// Leader returns the ready leader, if there is exactly one that can serve.
func (c *InmemCluster) Leader() *RaftNode {
	for _, n := range c.Nodes() {
		if n.IsLeader() {
			return n
		}
	}
	return nil
}

// WaitLeader waits for a ready leader.
func (c *InmemCluster) WaitLeader(timeout time.Duration) (*RaftNode, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if n := c.Leader(); n != nil {
			return n, nil
		}
		time.Sleep(5 * time.Millisecond)
	}
	return nil, errors.New("lockservice: no leader elected")
}

// Partition isolates node i from every other node; it keeps running.
func (c *InmemCluster) Partition(i int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cut[i] = true
	c.connectAll()
}

// Heal reconnects every partitioned node.
func (c *InmemCluster) Heal() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := range c.cut {
		c.cut[i] = false
	}
	c.connectAll()
}

// Stop shuts node i down, as a crash would.
func (c *InmemCluster) Stop(i int) {
	c.mu.Lock()
	n := c.nodes[i]
	c.down[i] = true
	c.connectAll()
	c.mu.Unlock()
	n.Close()
}

// Restart starts node i again over the Raft log and snapshots it had.
func (c *InmemCluster) Restart(i int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.down[i] {
		return errors.New("lockservice: node is running")
	}
	addr, t := raft.NewInmemTransport(c.addrs[i])
	c.trans[i], c.addrs[i] = t, addr
	c.down[i] = false
	c.connectAll()
	node, err := c.startNode(i, nil)
	if err != nil {
		return err
	}
	c.nodes[i] = node
	return nil
}

// Close stops every node.
func (c *InmemCluster) Close() {
	c.mu.Lock()
	nodes := append([]*RaftNode(nil), c.nodes...)
	c.mu.Unlock()
	for _, n := range nodes {
		if n != nil {
			n.Close()
		}
	}
}

// IndexOf returns the position of n in the cluster, or -1.
func (c *InmemCluster) IndexOf(n *RaftNode) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, m := range c.nodes {
		if m == n {
			return i
		}
	}
	return -1
}
