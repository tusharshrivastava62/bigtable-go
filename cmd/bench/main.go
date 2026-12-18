// Command bench runs the benchmarks and writes a JSON report.
//
//	go run ./cmd/bench -out bench/results.json
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"runtime/pprof"
	"strings"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/bench"
)

type report struct {
	Date      string                 `json:"date"`
	Commit    string                 `json:"commit"`
	Env       bench.Environment      `json:"environment"`
	Config    bench.Config           `json:"config"`
	LockLabel string                 `json:"lock_service"`
	Fsync     bool                   `json:"fsync"`
	Paper     []bench.Result         `json:"paper_section_7,omitempty"`
	YCSB      []bench.Result         `json:"ycsb,omitempty"`
	Recovery  []bench.RecoveryResult `json:"recovery,omitempty"`
}

func main() {
	var (
		out       = flag.String("out", "", "write the JSON report here")
		servers   = flag.Int("servers", 3, "tablet servers")
		lock      = flag.String("lock", "raft-disk", "lock service: single, raft-mem or raft-disk")
		rows      = flag.Int("rows", 50000, "rows in the table")
		vsize     = flag.Int("value-size", 1000, "bytes per value")
		clients   = flag.Int("clients", 32, "concurrent clients")
		dur       = flag.Duration("duration", 10*time.Second, "length of each time-limited workload")
		nosync    = flag.Bool("no-sync", false, "skip the commit log's fsync")
		cache     = flag.Int64("block-cache-bytes", 0, "block cache size per server")
		only      = flag.String("only", "paper,ycsb,recovery", "comma-separated: paper, ycsb, recovery")
		recRows   = flag.String("recovery-rows", "20000,80000", "table sizes for the recovery runs")
		keep      = flag.Bool("keep", false, "keep the data directory")
		profile   = flag.String("cpuprofile", "", "write a CPU profile here")
		workloads = flag.String("ycsb", "A,B,F", "YCSB workloads to run")
	)
	flag.Parse()

	if *profile != "" {
		f, err := os.Create(*profile)
		if err != nil {
			fatal(err)
		}
		pprof.StartCPUProfile(f)
		defer pprof.StopCPUProfile()
	}
	dir, err := os.MkdirTemp("", "bigtable-bench-")
	if err != nil {
		fatal(err)
	}
	if !*keep {
		defer os.RemoveAll(dir)
	}
	cfg := bench.Config{
		Dir: dir, Servers: *servers, Rows: *rows, ValueSize: *vsize, Clients: *clients, Duration: *dur,
		NoSync: *nosync, BlockCacheBytes: *cache,
	}
	switch *lock {
	case "single":
		cfg.LockNodes = 1
	case "raft-mem":
		cfg.LockNodes = 3
	case "raft-disk":
		cfg.LockNodes, cfg.LockDisk = 3, true
	default:
		fatal(fmt.Errorf("unknown -lock %q", *lock))
	}
	rep := report{Date: time.Now().UTC().Format("2006-01-02"), Commit: gitCommit(), Env: bench.Env(), Config: cfg, LockLabel: *lock, Fsync: !*nosync}
	want := map[string]bool{}
	for _, w := range strings.Split(*only, ",") {
		want[strings.TrimSpace(w)] = true
	}
	ctx := context.Background()
	fmt.Printf("%s, %d CPUs, go %s, %d servers, lock service %s, fsync %v\n\n", rep.Env.CPUModel, rep.Env.CPUs, rep.Env.GoVersion, *servers, *lock, !*nosync)

	if want["paper"] {
		b, err := bench.Start(ctx, withDir(cfg, dir, "paper"))
		if err != nil {
			fatal(err)
		}
		rep.Paper = b.Paper()
		b.Close()
		printResults("Section 7 workloads (1 KB values)", rep.Paper)
	}
	if want["ycsb"] {
		// Each workload gets a freshly loaded table, as YCSB does: a run that
		// follows another would inherit its unflushed versions and SSTables.
		for _, w := range strings.Split(*workloads, ",") {
			b, err := bench.Start(ctx, withDir(cfg, dir, "ycsb-"+w))
			if err != nil {
				fatal(err)
			}
			b.SequentialWrite()
			r, err := b.YCSB(w)
			b.Close()
			if err != nil {
				fatal(err)
			}
			rep.YCSB = append(rep.YCSB, r)
		}
		printResults("YCSB (Zipfian keys)", rep.YCSB)
	}
	if want["recovery"] {
		for i, n := range strings.Split(*recRows, ",") {
			var rows int
			fmt.Sscan(n, &rows)
			c := withDir(cfg, dir, fmt.Sprintf("recovery%d", i))
			c.Rows, c.MemtableBytes = rows, 256<<20
			b, err := bench.Start(ctx, c)
			if err != nil {
				fatal(err)
			}
			r, err := b.Recovery()
			b.Close()
			if err != nil {
				fatal(err)
			}
			rep.Recovery = append(rep.Recovery, r)
		}
		fmt.Println("Recovery of the busiest server's tablets after a crash (ms from the crash)")
		fmt.Printf("%8s %8s %10s %10s %10s %10s %10s %12s\n", "rows", "tablets", "detected", "sort", "assign", "replay", "readable", "records")
		for _, r := range rep.Recovery {
			fmt.Printf("%8d %8d %10.0f %10.0f %10.0f %10.0f %10.0f %12d\n", r.Rows, r.TabletsLost, r.DetectedMs, r.SortMs, r.LongestAssign, r.LongestReplay, r.AllReadableMs, r.RecordsReplayed)
		}
	}
	if *out != "" {
		b, _ := json.MarshalIndent(rep, "", "  ")
		if err := os.WriteFile(*out, append(b, '\n'), 0o644); err != nil {
			fatal(err)
		}
	}
}

func withDir(c bench.Config, base, name string) bench.Config {
	c.Dir = base + "/" + name
	os.MkdirAll(c.Dir, 0o755)
	return c
}

func printResults(title string, rs []bench.Result) {
	fmt.Println(title)
	fmt.Printf("%-20s %12s %8s %s\n", "workload", "ops/s", "errors", "latency µs (p50 / p99 / p99.9) by operation")
	for _, r := range rs {
		var parts []string
		for k, l := range r.Latency {
			parts = append(parts, fmt.Sprintf("%s %d / %d / %d", k, l.P50, l.P99, l.P999))
		}
		extra := ""
		if r.Retries > 0 {
			extra = fmt.Sprintf("  (%d read-modify-write retries)", r.Retries)
		}
		fmt.Printf("%-20s %12.0f %8d %s%s\n", r.Name, r.OpsPerSec, r.Errors, strings.Join(parts, "; "), extra)
	}
	fmt.Println()
}

func gitCommit() string {
	b, err := exec.Command("git", "rev-parse", "--short", "HEAD").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "bench:", err)
	os.Exit(1)
}
