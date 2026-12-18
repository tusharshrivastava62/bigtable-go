package lockservice

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/hashicorp/raft"
)

// DurableCluster is a lock service group whose replicas talk over loopback TCP
// and keep their Raft log and snapshots on disk (BoltDB), so every committed
// command waits for an fsync on a majority. It is what a deployment looks like,
// short of separate machines; tests that need fault controls use InmemCluster.
type DurableCluster struct {
	nodes []*RaftNode
}

// NewDurableCluster starts n replicas with state under dir and waits for a
// leader.
func NewDurableCluster(dir string, n int) (*DurableCluster, error) {
	var addrs []string
	var ls []net.Listener
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		ls = append(ls, l)
		addrs = append(addrs, l.Addr().String())
	}
	for _, l := range ls {
		l.Close()
	}
	var servers []raft.Server
	for i, a := range addrs {
		servers = append(servers, raft.Server{ID: raft.ServerID(fmt.Sprintf("n%d", i)), Address: raft.ServerAddress(a)})
	}
	c := &DurableCluster{}
	for i, a := range addrs {
		d := filepath.Join(dir, fmt.Sprintf("n%d", i))
		if err := os.MkdirAll(d, 0o755); err != nil {
			c.Close()
			return nil, err
		}
		node, err := NewRaftNode(NodeConfig{
			ID: fmt.Sprintf("n%d", i), Addr: raft.ServerAddress(a), BindAddr: a, DataDir: d, Bootstrap: servers,
		})
		if err != nil {
			c.Close()
			return nil, err
		}
		c.nodes = append(c.nodes, node)
	}
	cl := c.Client()
	deadline := time.Now().Add(15 * time.Second)
	for {
		if _, err := cl.Put(bgCtx(), "/.ready", []byte("x"), PutOptions{}); err == nil {
			return c, nil
		}
		if time.Now().After(deadline) {
			c.Close()
			return nil, fmt.Errorf("lockservice: no leader elected")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Client returns a Store that finds the leader.
func (c *DurableCluster) Client() *ClusterClient {
	return NewClusterClient(func() []*RaftNode { return c.nodes })
}

// Close stops every replica.
func (c *DurableCluster) Close() {
	for _, n := range c.nodes {
		n.Close()
	}
}

func bgCtx() context.Context { return context.Background() }
