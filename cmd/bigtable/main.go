// Command bigtable runs one component of bigtable-go as its own process: the lock
// service, the master, or a tablet server. Run a lock service first, then a master
// and as many tablet servers as you like, all pointed at the same lock service and
// the same shared data directory (which stands in for GFS).
//
//	bigtable lockservice -listen 127.0.0.1:7000
//	bigtable master -lock 127.0.0.1:7000 -data /var/bigtable
//	bigtable tabletserver -lock 127.0.0.1:7000 -data /var/bigtable
//
// "bigtable local -data DIR" starts all of them in one process, and the commands
// create-table, set, get, scan, incr and delete use a running cluster through the
// client library:
//
//	bigtable local -data /tmp/bt                      # prints ready local <lock address>
//	bigtable create-table -lock ADDR -table users -family info:3
//	bigtable set -lock ADDR -table users -row alice -col info:email -value a@example.com
//	bigtable get -lock ADDR -table users -row alice
//
// Each prints "ready <role> <address>" once it is serving. SIGTERM and SIGINT stop
// it cleanly; SIGKILL stops it the way a crash does.
package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/hashicorp/raft"
	"google.golang.org/grpc"

	"github.com/tusharshrivastava62/bigtable-go/internal/commitlog"
	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
	"github.com/tusharshrivastava62/bigtable-go/internal/lockservice"
	"github.com/tusharshrivastava62/bigtable-go/internal/master"
	"github.com/tusharshrivastava62/bigtable-go/internal/tabletserver"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	var err error
	switch os.Args[1] {
	case "lockservice":
		err = runLockService(ctx, os.Args[2:])
	case "master":
		err = runMaster(ctx, os.Args[2:])
	case "tabletserver":
		err = runTabletServer(ctx, os.Args[2:])
	case "local":
		err = runLocal(ctx, os.Args[2:])
	case "create-table":
		err = runCreateTable(ctx, os.Args[2:])
	case "set":
		err = runSet(ctx, os.Args[2:])
	case "get":
		err = runGet(ctx, os.Args[2:])
	case "scan":
		err = runScan(ctx, os.Args[2:])
	case "incr":
		err = runIncr(ctx, os.Args[2:])
	case "delete":
		err = runDelete(ctx, os.Args[2:])
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "bigtable:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage: bigtable <command> [flags]

servers:  lockservice, master, tabletserver, local (all of them in one process)
clients:  create-table, set, get, scan, incr, delete   (all take -lock)`)
	os.Exit(2)
}

// ready announces that the process is serving: "ready <role> <address> [id=<id>]".
func ready(role, addr string, extra ...string) {
	fmt.Println(strings.TrimSpace(fmt.Sprintf("ready %s %s %s", role, addr, strings.Join(extra, " "))))
}

func endpoints(s string) []string {
	var out []string
	for _, e := range strings.Split(s, ",") {
		if e = strings.TrimSpace(e); e != "" {
			out = append(out, e)
		}
	}
	return out
}

// runLockService runs the lock service. With no -raft-addr it is a single node
// with no replication, which loses its state if it stops; with one, it is a node of
// a Raft group.
func runLockService(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("lockservice", flag.ExitOnError)
	listen := fs.String("listen", "127.0.0.1:0", "gRPC address clients connect to")
	raftID := fs.String("raft-id", "", "this node's ID in a Raft group")
	raftAddr := fs.String("raft-addr", "", "address other nodes reach this one at; enables Raft")
	data := fs.String("data", "", "directory for the Raft log (in memory if empty)")
	bootstrap := fs.String("bootstrap", "", "initial group as id=addr,id=addr,... (first start only)")
	fs.Parse(args)

	var store lockservice.Store
	var closer func()
	if *raftAddr == "" {
		local := lockservice.NewLocalStore(lockservice.LocalOptions{})
		store, closer = local, func() { local.Close() }
	} else {
		var servers []raft.Server
		for _, p := range endpoints(*bootstrap) {
			id, addr, ok := strings.Cut(p, "=")
			if !ok {
				return fmt.Errorf("bad -bootstrap entry %q", p)
			}
			servers = append(servers, raft.Server{ID: raft.ServerID(id), Address: raft.ServerAddress(addr)})
		}
		if *data != "" {
			if err := os.MkdirAll(*data, 0o755); err != nil {
				return err
			}
		}
		node, err := lockservice.NewRaftNode(lockservice.NodeConfig{
			ID: *raftID, Addr: raft.ServerAddress(*raftAddr), BindAddr: *raftAddr, DataDir: *data, Bootstrap: servers,
		})
		if err != nil {
			return err
		}
		store, closer = node, func() { node.Close() }
	}
	defer closer()

	lis, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	srv := grpc.NewServer()
	lockservice.RegisterGRPC(srv, store)
	go srv.Serve(lis)
	ready("lockservice", lis.Addr().String())
	<-ctx.Done()
	srv.GracefulStop()
	return nil
}

func connectLock(addrs string) (*lockservice.FailoverStore, error) {
	eps := endpoints(addrs)
	if len(eps) == 0 {
		return nil, fmt.Errorf("-lock is required")
	}
	return lockservice.NewRemoteStore(eps)
}

func runMaster(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("master", flag.ExitOnError)
	lockAddrs := fs.String("lock", "", "lock service endpoints, comma separated")
	data := fs.String("data", "", "shared data directory")
	listen := fs.String("listen", "127.0.0.1:0", "address the master serves on")
	ttl := fs.Duration("ttl", 3*time.Second, "lock service session lease")
	gcEvery := fs.Duration("gc-interval", 0, "run SSTable and log garbage collection this often (0 = never)")
	balance := fs.Duration("balance-interval", 0, "balance tablets this often (0 = never)")
	fs.Parse(args)

	lock, err := connectLock(*lockAddrs)
	if err != nil {
		return err
	}
	defer lock.Close()
	files, err := gfs.NewLocal(*data)
	if err != nil {
		return err
	}
	m, err := master.New(master.Config{
		ListenAddr: *listen, FS: files, Lock: lock, SessionTTL: *ttl,
		GCInterval: *gcEvery, BalanceInterval: *balance,
	})
	if err != nil {
		return err
	}
	if err := m.Start(ctx); err != nil {
		return err
	}
	ready("master", m.Addr())
	<-ctx.Done()
	sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return m.Stop(sctx)
}

func runTabletServer(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("tabletserver", flag.ExitOnError)
	lockAddrs := fs.String("lock", "", "lock service endpoints, comma separated")
	data := fs.String("data", "", "shared data directory")
	id := fs.String("id", "", "server ID (default ts-<port>); a restart with the same ID replays its own log")
	listen := fs.String("listen", "127.0.0.1:0", "address the server serves on")
	ttl := fs.Duration("ttl", 3*time.Second, "lock service session lease")
	memtable := fs.Int64("memtable-bytes", 0, "memtable size that triggers a flush (default 4MB)")
	blockCache := fs.Int64("block-cache-bytes", 0, "memory for the SSTable block cache (default off)")
	split := fs.Int64("split-bytes", 0, "split a tablet when its own SSTables reach this size (0 = never)")
	segment := fs.Int64("log-segment-bytes", 0, "commit log segment size (default 64MB)")
	fs.Parse(args)

	lock, err := connectLock(*lockAddrs)
	if err != nil {
		return err
	}
	defer lock.Close()
	files, err := gfs.NewLocal(*data)
	if err != nil {
		return err
	}
	s, err := tabletserver.New(tabletserver.Config{
		ID: *id, ListenAddr: *listen, FS: files, Lock: lock, SessionTTL: *ttl,
		MemtableBytes: *memtable, BlockCacheBytes: *blockCache, SplitBytes: *split,
		CommitLog: commitlog.Options{SegmentSize: *segment},
	})
	if err != nil {
		return err
	}
	if err := s.Start(ctx); err != nil {
		return err
	}
	ready("tabletserver", s.Addr(), "id="+s.ID())
	select {
	case <-ctx.Done():
	case <-s.Lost():
		fmt.Fprintln(os.Stderr, "bigtable: lost the lock service session; exiting")
		return fmt.Errorf("session lost")
	}
	sctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return s.Stop(sctx)
}
