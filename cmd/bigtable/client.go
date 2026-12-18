package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	"github.com/tusharshrivastava62/bigtable-go/internal/client"
	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
	"github.com/tusharshrivastava62/bigtable-go/internal/lockservice"
	"github.com/tusharshrivastava62/bigtable-go/internal/master"
	pb "github.com/tusharshrivastava62/bigtable-go/internal/proto"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
	"github.com/tusharshrivastava62/bigtable-go/internal/tabletserver"
)

// The commands below talk to a running cluster the way an application would,
// through the client library. They all take -lock, the lock service endpoints.

type connection struct {
	lock *lockservice.FailoverStore
	c    *client.Client
}

func connect(fs *flag.FlagSet, args []string) (*connection, func(), error) {
	lockAddrs := fs.String("lock", "", "lock service endpoints, comma separated")
	fs.Parse(args)
	lock, err := connectLock(*lockAddrs)
	if err != nil {
		return nil, nil, err
	}
	cn := &connection{lock: lock, c: client.New(lock, client.Options{})}
	return cn, func() { cn.c.Close(); lock.Close() }, nil
}

// column parses "family:qualifier".
func column(s string) (family, qualifier string, err error) {
	f, q, ok := strings.Cut(s, ":")
	if !ok || f == "" {
		return "", "", fmt.Errorf("column %q should be family:qualifier", s)
	}
	return f, q, nil
}

type listFlag []string

func (l *listFlag) String() string     { return strings.Join(*l, ",") }
func (l *listFlag) Set(v string) error { *l = append(*l, v); return nil }

func readOptions(cols listFlag, versions int) (tablet.ReadOptions, error) {
	o := tablet.ReadOptions{MaxVersions: versions}
	for _, c := range cols {
		f, q, err := column(c)
		if err != nil {
			return o, err
		}
		o.Columns = append(o.Columns, tablet.ColumnFilter{Family: f, Qualifier: q, AnyQualifier: q == "*"})
	}
	return o, nil
}

func printCell(row string, c cell.Cell) {
	fmt.Printf("%s\t%s:%s\t@%d\t%q\n", row, c.Key.Family, c.Key.Qualifier, c.Key.Timestamp, c.Value)
}

func runCreateTable(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("create-table", flag.ExitOnError)
	name := fs.String("table", "", "table name")
	splits := fs.String("split", "", "row keys to split the table at, comma separated")
	var families listFlag
	fs.Var(&families, "family", "column family as name or name:max-versions (repeatable)")
	maxAge := fs.Duration("max-age", 0, "discard versions older than this in every family (0 = keep)")
	cn, closeAll, err := connect(fs, args)
	if err != nil {
		return err
	}
	defer closeAll()
	if *name == "" || len(families) == 0 {
		return fmt.Errorf("-table and at least one -family are required")
	}
	req := &pb.CreateTableRequest{Table: *name, SplitRows: endpoints(*splits)}
	for _, f := range families {
		n, v, _ := strings.Cut(f, ":")
		spec := &pb.ColumnFamilySpec{Name: n, MaxAgeMicros: maxAge.Microseconds()}
		if v != "" {
			m, err := strconv.Atoi(v)
			if err != nil {
				return fmt.Errorf("family %q: %w", f, err)
			}
			spec.MaxVersions = int32(m)
		}
		req.Families = append(req.Families, spec)
	}
	mc, closeConn, err := master.Connect(ctx, cn.lock)
	if err != nil {
		return err
	}
	defer closeConn()
	_, err = mc.CreateTable(ctx, req)
	return err
}

func runSet(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("set", flag.ExitOnError)
	tbl := fs.String("table", "", "table")
	row := fs.String("row", "", "row key")
	col := fs.String("col", "", "family:qualifier")
	val := fs.String("value", "", "value")
	ts := fs.Int64("ts", 0, "timestamp in microseconds (0 = assigned by the server)")
	cn, closeAll, err := connect(fs, args)
	if err != nil {
		return err
	}
	defer closeAll()
	f, q, err := column(*col)
	if err != nil {
		return err
	}
	got, err := cn.c.Mutate(ctx, *tbl, *row, []tablet.Mutation{tablet.SetAt(f, q, *ts, []byte(*val))})
	if err != nil {
		return err
	}
	fmt.Println(got)
	return nil
}

func runIncr(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("incr", flag.ExitOnError)
	tbl := fs.String("table", "", "table")
	row := fs.String("row", "", "row key")
	col := fs.String("col", "", "family:qualifier")
	delta := fs.Int64("delta", 1, "amount to add")
	cn, closeAll, err := connect(fs, args)
	if err != nil {
		return err
	}
	defer closeAll()
	f, q, err := column(*col)
	if err != nil {
		return err
	}
	if _, err := cn.c.Mutate(ctx, *tbl, *row, []tablet.Mutation{tablet.Increment(f, q, *delta)}); err != nil {
		return err
	}
	cs, err := cn.c.Read(ctx, *tbl, *row, tablet.ReadOptions{Columns: []tablet.ColumnFilter{{Family: f, Qualifier: q}}})
	if err != nil {
		return err
	}
	for _, c := range cs {
		n, err := tablet.DecodeCounter(c.Value)
		if err != nil {
			return err
		}
		fmt.Println(n)
	}
	return nil
}

func runDelete(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("delete", flag.ExitOnError)
	tbl := fs.String("table", "", "table")
	row := fs.String("row", "", "row key")
	col := fs.String("col", "", "family:qualifier to delete (the whole row if empty)")
	cn, closeAll, err := connect(fs, args)
	if err != nil {
		return err
	}
	defer closeAll()
	m := tablet.DeleteRow()
	if *col != "" {
		f, q, err := column(*col)
		if err != nil {
			return err
		}
		m = tablet.DeleteColumn(f, q)
	}
	_, err = cn.c.Mutate(ctx, *tbl, *row, []tablet.Mutation{m})
	return err
}

func runGet(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("get", flag.ExitOnError)
	tbl := fs.String("table", "", "table")
	row := fs.String("row", "", "row key")
	versions := fs.Int("versions", 1, "versions per column (-1 = all)")
	var cols listFlag
	fs.Var(&cols, "col", "family:qualifier, or family:* for a whole family (repeatable)")
	cn, closeAll, err := connect(fs, args)
	if err != nil {
		return err
	}
	defer closeAll()
	opts, err := readOptions(cols, *versions)
	if err != nil {
		return err
	}
	cs, err := cn.c.Read(ctx, *tbl, *row, opts)
	if err != nil {
		return err
	}
	for _, c := range cs {
		printCell(*row, c)
	}
	return nil
}

func runScan(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("scan", flag.ExitOnError)
	tbl := fs.String("table", "", "table")
	start := fs.String("start", "", "first row (inclusive)")
	end := fs.String("end", "", "last row (exclusive; empty = end of table)")
	limit := fs.Int64("limit", 0, "most rows to return (0 = all)")
	versions := fs.Int("versions", 1, "versions per column (-1 = all)")
	var cols listFlag
	fs.Var(&cols, "col", "family:qualifier, or family:* for a whole family (repeatable)")
	cn, closeAll, err := connect(fs, args)
	if err != nil {
		return err
	}
	defer closeAll()
	opts, err := readOptions(cols, *versions)
	if err != nil {
		return err
	}
	return cn.c.Scan(ctx, *tbl, *start, *end, opts, *limit, func(c cell.Cell) bool {
		printCell(c.Key.Row, c)
		return true
	})
}

// runLocal runs a whole cluster in this process, for trying the other commands:
// a lock service, a master and several tablet servers over one directory.
func runLocal(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("local", flag.ExitOnError)
	data := fs.String("data", "", "data directory")
	n := fs.Int("servers", 3, "tablet servers")
	listen := fs.String("listen", "127.0.0.1:0", "address of the lock service")
	ttl := fs.Duration("ttl", 3*time.Second, "lock service session lease")
	fs.Parse(args)
	if *data == "" {
		return fmt.Errorf("-data is required")
	}
	files, err := gfs.NewLocal(*data)
	if err != nil {
		return err
	}
	store := lockservice.NewLocalStore(lockservice.LocalOptions{})
	defer store.Close()
	lis, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	srv := grpc.NewServer()
	lockservice.RegisterGRPC(srv, store)
	go srv.Serve(lis)
	defer srv.GracefulStop()

	m, err := master.New(master.Config{ListenAddr: "127.0.0.1:0", FS: files, Lock: store, SessionTTL: *ttl,
		GCInterval: time.Minute, BalanceInterval: 10 * time.Second})
	if err != nil {
		return err
	}
	if err := m.Start(ctx); err != nil {
		return err
	}
	var servers []*tabletserver.Server
	for i := 0; i < *n; i++ {
		s, err := tabletserver.New(tabletserver.Config{ID: fmt.Sprintf("ts-%d", i), ListenAddr: "127.0.0.1:0", FS: files, Lock: store, SessionTTL: *ttl})
		if err != nil {
			return err
		}
		if err := s.Start(ctx); err != nil {
			return err
		}
		servers = append(servers, s)
	}
	ready("local", lis.Addr().String())
	fmt.Fprintf(os.Stderr, "bigtable: lock service on %s, one master, %d tablet servers; data in %s\n", lis.Addr(), *n, *data)
	<-ctx.Done()
	sctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, s := range servers {
		s.Stop(sctx)
	}
	return m.Stop(sctx)
}
