package lockservice

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

// freeAddrs reserves n loopback addresses.
func freeAddrs(tb testing.TB, n int) []string {
	tb.Helper()
	var ls []net.Listener
	var out []string
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			tb.Fatal(err)
		}
		ls = append(ls, l)
		out = append(out, l.Addr().String())
	}
	for _, l := range ls {
		l.Close()
	}
	return out
}

// tcpCluster starts three replicas that talk over loopback TCP and keep their
// Raft log in BoltDB under dir, so every commit waits for an fsync.
func tcpCluster(tb testing.TB, dir string) Store {
	tb.Helper()
	addrs := freeAddrs(tb, 3)
	var servers []raft.Server
	for i, a := range addrs {
		servers = append(servers, raft.Server{ID: raft.ServerID(fmt.Sprintf("n%d", i)), Address: raft.ServerAddress(a)})
	}
	var nodes []*RaftNode
	for i, a := range addrs {
		d := filepath.Join(dir, fmt.Sprintf("n%d", i))
		if err := mkdir(d); err != nil {
			tb.Fatal(err)
		}
		n, err := NewRaftNode(NodeConfig{
			ID: fmt.Sprintf("n%d", i), Addr: raft.ServerAddress(a), BindAddr: a, DataDir: d, Bootstrap: servers,
		})
		if err != nil {
			tb.Fatal(err)
		}
		tb.Cleanup(func() { n.Close() })
		nodes = append(nodes, n)
	}
	c := NewClusterClient(func() []*RaftNode { return nodes })
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := c.Put(bg(), "/warm", []byte("x"), PutOptions{}); err == nil {
			return c
		}
		if time.Now().After(deadline) {
			tb.Fatal("no leader")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func compareStores(b *testing.B) map[string]Store {
	local := NewLocalStore(LocalOptions{})
	b.Cleanup(func() { local.Close() })
	mem, err := NewInmemCluster(3, ClusterOptions{})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(mem.Close)
	if _, err := mem.WaitLeader(5 * time.Second); err != nil {
		b.Fatal(err)
	}
	return map[string]Store{
		"local":          local,
		"raft3-inmem":    mem.Client(),
		"raft3-tcp-bolt": tcpCluster(b, b.TempDir()),
	}
}

// BenchmarkCompare measures the operations the rest of the system depends on,
// with one caller and with 16 in parallel (group commit across callers).
func BenchmarkCompare(b *testing.B) {
	for name, s := range compareStores(b) {
		for _, par := range []int{1, 16} {
			b.Run(fmt.Sprintf("%s/put/p%d", name, par), func(b *testing.B) {
				b.SetParallelism(par)
				var k atomic.Int64
				data := make([]byte, 100)
				b.RunParallel(func(pb *testing.PB) {
					path := fmt.Sprintf("/bench/k%d", k.Add(1))
					for pb.Next() {
						if _, err := s.Put(bg(), path, data, PutOptions{}); err != nil {
							b.Error(err)
							return
						}
					}
				})
			})
			b.Run(fmt.Sprintf("%s/get/p%d", name, par), func(b *testing.B) {
				s.Put(bg(), "/bench/r", []byte("v"), PutOptions{})
				b.SetParallelism(par)
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						if _, err := s.Get(bg(), "/bench/r"); err != nil {
							b.Error(err)
							return
						}
					}
				})
			})
			b.Run(fmt.Sprintf("%s/keepalive/p%d", name, par), func(b *testing.B) {
				id, _ := s.OpenSession(bg(), time.Hour)
				b.SetParallelism(par)
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						if err := s.KeepAlive(bg(), id); err != nil {
							b.Error(err)
							return
						}
					}
				})
			})
		}
	}
}

func mkdir(d string) error { return os.MkdirAll(d, 0o755) }
