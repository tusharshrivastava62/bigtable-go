package lockservice

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

func durable(b *testing.B) Store {
	c, err := NewDurableCluster(b.TempDir(), 3)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(c.Close)
	return c.Client()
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
		"raft3-tcp-bolt": durable(b),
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
