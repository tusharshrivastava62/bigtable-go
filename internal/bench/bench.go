// Package bench runs the measurements: the workloads of the paper's Section 7,
// YCSB workloads A, B and F, and the time to recover a dead server's tablets.
// Everything runs in one process against a cluster started by internal/cluster,
// with real files, real fsyncs and gRPC between client and servers.
package bench

import (
	"context"
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	"github.com/tusharshrivastava62/bigtable-go/internal/cluster"
	"github.com/tusharshrivastava62/bigtable-go/internal/commitlog"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
	"github.com/tusharshrivastava62/bigtable-go/internal/tabletserver"
)

const (
	table  = "usertable"
	family = "f"
	column = "v"
)

// Config describes one cluster and the data in it.
type Config struct {
	Dir       string
	Servers   int
	LockNodes int  // 1 for a single node, 3 for Raft
	LockDisk  bool // Raft replicas over TCP with BoltDB on disk, not in memory
	// TabletsPerServer is how many tablets the table is split into per server.
	TabletsPerServer int
	Rows             int
	ValueSize        int
	Clients          int
	// Duration bounds each time-limited workload.
	Duration time.Duration
	// NoSync skips the commit log's fsync.
	NoSync          bool
	MemtableBytes   int64
	BlockCacheBytes int64
}

func (c *Config) fill() {
	if c.Servers <= 0 {
		c.Servers = 3
	}
	if c.LockNodes <= 0 {
		c.LockNodes = 1
	}
	if c.TabletsPerServer <= 0 {
		c.TabletsPerServer = 2
	}
	if c.Rows <= 0 {
		c.Rows = 50000
	}
	if c.ValueSize <= 0 {
		c.ValueSize = 1000
	}
	if c.Clients <= 0 {
		c.Clients = 32
	}
	if c.Duration <= 0 {
		c.Duration = 10 * time.Second
	}
}

// Latency summarizes a histogram, in microseconds.
type Latency struct {
	Count int64   `json:"count"`
	Mean  float64 `json:"mean_us"`
	P50   int64   `json:"p50_us"`
	P95   int64   `json:"p95_us"`
	P99   int64   `json:"p99_us"`
	P999  int64   `json:"p99_9_us"`
	Max   int64   `json:"max_us"`
}

func summarize(h *hdrhistogram.Histogram) Latency {
	return Latency{Count: h.TotalCount(), Mean: h.Mean(), P50: h.ValueAtQuantile(50), P95: h.ValueAtQuantile(95),
		P99: h.ValueAtQuantile(99), P999: h.ValueAtQuantile(99.9), Max: h.Max()}
}

// Result is one workload's outcome.
type Result struct {
	Name      string             `json:"name"`
	Ops       int64              `json:"ops"`
	Errors    int64              `json:"errors"`
	Seconds   float64            `json:"seconds"`
	OpsPerSec float64            `json:"ops_per_sec"`
	Latency   map[string]Latency `json:"latency_us"`
	// Retries counts read-modify-write attempts lost to a concurrent writer.
	Retries int64 `json:"rmw_retries,omitempty"`
}

// Bench is a running cluster loaded with a table.
type Bench struct {
	Cfg Config
	C   *cluster.Cluster
	ctx context.Context
}

func rowKey(i int) string { return fmt.Sprintf("user%08d", i) }

// Start brings the cluster up and creates the table, split evenly.
func Start(ctx context.Context, cfg Config) (*Bench, error) {
	cfg.fill()
	opts := cluster.Options{
		Dir: cfg.Dir, Servers: cfg.Servers, LockNodes: cfg.LockNodes, Masters: 1, SessionTTL: 3 * time.Second,
		Server: func(s *tabletserver.Config) {
			s.CommitLog = commitlog.Options{NoSync: cfg.NoSync}
			if cfg.MemtableBytes > 0 {
				s.MemtableBytes = cfg.MemtableBytes
			}
			s.BlockCacheBytes = cfg.BlockCacheBytes
		},
	}
	if cfg.LockDisk {
		opts.LockDir = cfg.Dir + "/lock"
	}
	c, err := cluster.Start(ctx, opts)
	if err != nil {
		return nil, err
	}
	var splits []string
	n := cfg.Servers * cfg.TabletsPerServer
	for i := 1; i < n; i++ {
		splits = append(splits, rowKey(cfg.Rows*i/n))
	}
	if err := c.CreateTable(ctx, table, []cluster.FamilySpec{{Name: family, MaxVersions: 1}}, splits); err != nil {
		c.Close()
		return nil, err
	}
	return &Bench{Cfg: cfg, C: c, ctx: ctx}, nil
}

// Close stops the cluster.
func (b *Bench) Close() { b.C.Close() }

func (b *Bench) value(rng *rand.Rand) []byte {
	v := make([]byte, b.Cfg.ValueSize)
	rng.Read(v)
	return v
}

// runner runs fn on Clients goroutines until stop reports true or fn says done.
// Each goroutine owns its random generator and its histograms.
type op func(w int, rng *rand.Rand, rec func(kind string, d time.Duration)) (done bool, err error)

func (b *Bench) run(name string, limit time.Duration, fn op) Result {
	var ops, errs atomic.Int64
	hists := make([]map[string]*hdrhistogram.Histogram, b.Cfg.Clients)
	var wg sync.WaitGroup
	start := time.Now()
	deadline := start.Add(limit)
	for w := 0; w < b.Cfg.Clients; w++ {
		hists[w] = map[string]*hdrhistogram.Histogram{}
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w)*7919 + 1))
			rec := func(kind string, d time.Duration) {
				h := hists[w][kind]
				if h == nil {
					h = hdrhistogram.New(1, int64(time.Minute/time.Microsecond), 3)
					hists[w][kind] = h
				}
				h.RecordValue(max(d.Microseconds(), 1))
			}
			for limit == 0 || time.Now().Before(deadline) {
				done, err := fn(w, rng, rec)
				if err != nil {
					errs.Add(1)
				} else {
					ops.Add(1)
				}
				if done {
					return
				}
			}
		}(w)
	}
	wg.Wait()
	el := time.Since(start).Seconds()
	merged := map[string]*hdrhistogram.Histogram{}
	for _, m := range hists {
		for k, h := range m {
			if merged[k] == nil {
				merged[k] = hdrhistogram.New(1, int64(time.Minute/time.Microsecond), 3)
			}
			merged[k].Merge(h)
		}
	}
	r := Result{Name: name, Ops: ops.Load(), Errors: errs.Load(), Seconds: el, OpsPerSec: float64(ops.Load()) / el, Latency: map[string]Latency{}}
	for k, h := range merged {
		r.Latency[k] = summarize(h)
	}
	return r
}

// timed runs f and records its duration under kind.
func timed(rec func(string, time.Duration), kind string, f func() error) error {
	t := time.Now()
	err := f()
	if err == nil {
		rec(kind, time.Since(t))
	}
	return err
}

func (b *Bench) write(row string, v []byte) error {
	_, err := b.C.Client.Mutate(b.ctx, table, row, []tablet.Mutation{tablet.Set(family, column, v)})
	return err
}

func (b *Bench) read(row string) error {
	cs, err := b.C.Client.Read(b.ctx, table, row, tablet.ReadOptions{})
	if err == nil && len(cs) != 1 {
		return fmt.Errorf("row %s: %d cells", row, len(cs))
	}
	return err
}

// chunk returns the rows [lo, hi) client w owns when the table is divided among
// the clients.
func (b *Bench) chunk(w int) (lo, hi int) {
	n := b.Cfg.Clients
	return b.Cfg.Rows * w / n, b.Cfg.Rows * (w + 1) / n
}

// SequentialWrite writes every row once, in key order within each client's
// chunk. It is also what loads the table.
func (b *Bench) SequentialWrite() Result {
	next := make([]int, b.Cfg.Clients)
	for w := range next {
		next[w], _ = b.chunk(w)
	}
	return b.run("sequential write", 0, func(w int, rng *rand.Rand, rec func(string, time.Duration)) (bool, error) {
		_, hi := b.chunk(w)
		i := next[w]
		if i >= hi {
			return true, nil
		}
		next[w]++
		return next[w] >= hi, timed(rec, "write", func() error { return b.write(rowKey(i), b.value(rng)) })
	})
}

// SequentialRead reads every row once in key order within each client's chunk.
func (b *Bench) SequentialRead() Result {
	next := make([]int, b.Cfg.Clients)
	for w := range next {
		next[w], _ = b.chunk(w)
	}
	return b.run("sequential read", 0, func(w int, rng *rand.Rand, rec func(string, time.Duration)) (bool, error) {
		_, hi := b.chunk(w)
		i := next[w]
		if i >= hi {
			return true, nil
		}
		next[w]++
		return next[w] >= hi, timed(rec, "read", func() error { return b.read(rowKey(i)) })
	})
}

// RandomRead reads uniformly random rows.
func (b *Bench) RandomRead() Result {
	return b.run("random read", b.Cfg.Duration, func(_ int, rng *rand.Rand, rec func(string, time.Duration)) (bool, error) {
		return false, timed(rec, "read", func() error { return b.read(rowKey(rng.Intn(b.Cfg.Rows))) })
	})
}

// RandomWrite overwrites uniformly random rows.
func (b *Bench) RandomWrite() Result {
	return b.run("random write", b.Cfg.Duration, func(_ int, rng *rand.Rand, rec func(string, time.Duration)) (bool, error) {
		return false, timed(rec, "write", func() error { return b.write(rowKey(rng.Intn(b.Cfg.Rows)), b.value(rng)) })
	})
}

// Scan reads every row with scans over each client's chunk. An operation is a
// row delivered.
func (b *Bench) Scan() Result {
	return b.run("scan", 0, func(w int, rng *rand.Rand, rec func(string, time.Duration)) (bool, error) {
		lo, hi := b.chunk(w)
		t := time.Now()
		var rows int
		err := b.C.Client.Scan(b.ctx, table, rowKey(lo), rowKey(hi), tablet.ReadOptions{}, 0, func(cell.Cell) bool { rows++; return true })
		if err == nil && rows != hi-lo {
			err = fmt.Errorf("scan [%d,%d) returned %d rows", lo, hi, rows)
		}
		if err == nil {
			rec("scan", time.Since(t))
		}
		return true, err
	})
}

// scanRows converts the scan result to rows per second: the scan runs one
// operation per client, each delivering its chunk.
func (b *Bench) scanRows(r Result) Result {
	r.Ops = int64(b.Cfg.Rows)
	r.OpsPerSec = float64(r.Ops) / r.Seconds
	return r
}

// YCSB runs one of the workloads A (50% read, 50% update), B (95% read, 5%
// update) or F (50% read, 50% read-modify-write) over a Zipfian key choice.
func (b *Bench) YCSB(workload string) (Result, error) {
	var readFrac float64
	switch workload {
	case "A", "F":
		readFrac = 0.5
	case "B":
		readFrac = 0.95
	default:
		return Result{}, fmt.Errorf("bench: unknown workload %q", workload)
	}
	var retries atomic.Int64
	zipfs := make([]*rand.Zipf, b.Cfg.Clients)
	r := b.run("YCSB "+workload, b.Cfg.Duration, func(w int, rng *rand.Rand, rec func(string, time.Duration)) (bool, error) {
		if zipfs[w] == nil {
			// The constant is Go's smallest legal exponent; YCSB's is 0.99.
			zipfs[w] = rand.NewZipf(rng, 1.01, 1, uint64(b.Cfg.Rows-1))
		}
		row := rowKey(int(zipfs[w].Uint64()))
		if rng.Float64() < readFrac {
			return false, timed(rec, "read", func() error { return b.read(row) })
		}
		if workload != "F" {
			return false, timed(rec, "update", func() error { return b.write(row, b.value(rng)) })
		}
		return false, timed(rec, "read-modify-write", func() error {
			attempt := 0
			for {
				cs, err := b.C.Client.Read(b.ctx, table, row, tablet.ReadOptions{})
				if err != nil {
					return err
				}
				var ts int64
				if len(cs) > 0 {
					ts = cs[0].Key.Timestamp
				}
				_, applied, err := b.C.Client.MutateIf(b.ctx, table, row,
					[]tablet.Check{{Family: family, Qualifier: column, Timestamp: ts}},
					[]tablet.Mutation{tablet.Set(family, column, b.value(rng))})
				if err != nil {
					return err
				}
				if applied {
					return nil
				}
				retries.Add(1)
				// Lost the race for a hot row: wait a random, growing time before
				// reading again, so the writers do not collide in lockstep.
				attempt++
				time.Sleep(time.Duration(rng.Int63n(int64(50*time.Microsecond) << min(attempt, 8))))
			}
		})
	})
	r.Retries = retries.Load()
	return r, nil
}

// Paper runs the Section 7 workloads in an order that loads the table first.
func (b *Bench) Paper() []Result {
	out := []Result{b.SequentialWrite()}
	out = append(out, b.SequentialRead(), b.RandomRead())
	out = append(out, b.scanRows(b.Scan()))
	out = append(out, b.RandomWrite())
	return out
}

// Environment describes where the numbers came from.
type Environment struct {
	GoVersion string `json:"go_version"`
	OS, Arch  string
	CPUs      int    `json:"cpus"`
	CPUModel  string `json:"cpu_model,omitempty"`
}

func Env() Environment {
	return Environment{GoVersion: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH, CPUs: runtime.NumCPU(), CPUModel: cpuModel()}
}
