// Package chaos runs a workload against a cluster while a nemesis breaks it, then
// checks what the clients saw. The workload's operations are recorded, and the
// history must be linearizable row by row (internal/linearize). The nemesis
// kills tablet servers and masters, partitions members of the lock service's
// Raft group, and turns network and disk faults on and off.
//
// A run is driven by a seed. The seed fixes the nemesis's schedule and each
// client's sequence of operations, so a failing seed can be run again, but the
// interleaving of goroutines and the timing of the faults are not under its
// control, so a replay is not guaranteed to fail the same way.
package chaos

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/client"
	"github.com/tusharshrivastava62/bigtable-go/internal/cluster"
	"github.com/tusharshrivastava62/bigtable-go/internal/faults"
	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
	"github.com/tusharshrivastava62/bigtable-go/internal/linearize"
	"github.com/tusharshrivastava62/bigtable-go/internal/master"
	"github.com/tusharshrivastava62/bigtable-go/internal/sstable"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
	"github.com/tusharshrivastava62/bigtable-go/internal/tabletserver"
)

// Config describes one run.
type Config struct {
	Seed     int64
	Dir      string
	Duration time.Duration // how long the nemesis and the workload run
	Clients  int           // default 6
	// Registers and Counters are how many rows of each kind the workload uses.
	// Few rows means a lot of contention. Defaults 6 and 3.
	Registers, Counters int
	// Nemesis lists what the nemesis may do. Empty means everything.
	Nemesis []string
}

// Everything the nemesis can do.
const (
	KillServer    = "kill-server"
	KillMaster    = "kill-master"
	PartitionLock = "partition-lock"
	NetFaults     = "net-faults"
	DiskFaults    = "disk-faults"
	TornWrite     = "torn-write"
)

var allNemesis = []string{KillServer, KillMaster, PartitionLock, NetFaults, DiskFaults, TornWrite}

// Report is what a run found.
type Report struct {
	Seed       int64
	Operations int
	Acked      int // mutations acknowledged
	Ambiguous  int // mutations that failed with their outcome open
	Refused    int // mutations refused outright
	Reads      int
	ReadErrors int
	Nemesis    []string // what the nemesis did, in order
	Faults     map[string]int
	Result     linearize.Result
	Lost       []string // rows whose final value could not be read
	// Anomalies are errors that mean the cluster broke one of its own
	// invariants, not that it was unavailable.
	Anomalies []string
}

// OK is true if the history was linearizable.
func (r *Report) OK() bool { return r.Result.Ok && len(r.Lost) == 0 && len(r.Anomalies) == 0 }

// String formats the report for a failure message or a log.
func (r *Report) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "seed %d: %d operations (%d writes acknowledged, %d outcome unknown, %d refused, %d reads, %d failed reads)\n",
		r.Seed, r.Operations, r.Acked, r.Ambiguous, r.Refused, r.Reads, r.ReadErrors)
	fmt.Fprintf(&b, "checked %d rows, %d unresolved\n", r.Result.Rows, r.Result.Unknown)
	fmt.Fprintf(&b, "nemesis: %s\n", strings.Join(r.Nemesis, ", "))
	fmt.Fprintf(&b, "faults injected: %v\n", r.Faults)
	for _, v := range r.Result.Violations {
		b.WriteString(v)
	}
	for _, a := range r.Anomalies {
		fmt.Fprintf(&b, "anomaly: %s\n", a)
	}
	for _, l := range r.Lost {
		fmt.Fprintf(&b, "row %s\ncould not be read for a minute after the faults stopped\n", l)
	}
	return b.String()
}

func serverConfig(cfg *tabletserver.Config) {
	cfg.SplitBytes = 24 << 10
	cfg.MemtableBytes = 8 << 10
	cfg.SSTable = sstable.WriterOptions{BlockSize: 1024}
	cfg.SplitCheckInterval = 100 * time.Millisecond
}

var families = []cluster.FamilySpec{{Name: "f", MaxVersions: 1}}

// Run starts a cluster, runs the workload under the nemesis, stops the faults,
// reads every row back, and checks the history.
func Run(ctx context.Context, cfg Config) (*Report, error) {
	if cfg.Clients <= 0 {
		cfg.Clients = 6
	}
	if cfg.Registers <= 0 {
		cfg.Registers = 6
	}
	if cfg.Counters <= 0 {
		cfg.Counters = 3
	}
	if len(cfg.Nemesis) == 0 {
		cfg.Nemesis = allNemesis
	}
	fc := faults.New(cfg.Seed)
	c, err := cluster.Start(ctx, cluster.Options{
		Dir: cfg.Dir, Servers: 4, Masters: 2, LockNodes: 3, SessionTTL: 600 * time.Millisecond,
		Server: serverConfig,
		WrapFS: func(fs gfs.FS) gfs.FS { return fc.WrapFS(fs) },
	})
	if err != nil {
		return nil, err
	}
	defer c.Close()
	if err := c.CreateTable(ctx, "t", families, nil); err != nil {
		return nil, err
	}

	rep := &Report{Seed: cfg.Seed}
	hist := client.NewHistory()
	newClient := func() *client.Client {
		return client.New(c.Lock, client.Options{
			MaxAttempts: 8, AttemptTimeout: 1500 * time.Millisecond,
			History: hist, DialOptions: fc.DialOptions(),
		})
	}

	var rows []string
	for i := 0; i < cfg.Registers; i++ {
		rows = append(rows, fmt.Sprintf("reg%02d", i))
	}
	for i := 0; i < cfg.Counters; i++ {
		rows = append(rows, fmt.Sprintf("ctr%02d", i))
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < cfg.Clients; i++ {
		wg.Add(1)
		cl := newClient()
		go func(i int, cl *client.Client) {
			defer wg.Done()
			defer cl.Close()
			workload(ctx, cl, rand.New(rand.NewSource(cfg.Seed*1000+int64(i))), i, cfg, stop)
		}(i, cl)
	}

	sv := newSupervisor(ctx, c, 2)
	repairStop := make(chan struct{})
	var repairDone sync.WaitGroup
	repairDone.Add(1)
	go func() { defer repairDone.Done(); sv.repair(repairStop, 4) }()
	nem := &nemesis{c: c, fc: fc, sv: sv, rng: rand.New(rand.NewSource(cfg.Seed)), cfg: cfg, ctx: ctx}
	nem.run(time.Now().Add(cfg.Duration))
	close(stop)
	wg.Wait()

	// Stop breaking things, let the cluster settle, and read every row. A write
	// the cluster lost shows up as a read that disagrees with the history.
	nem.heal()
	fc.Quiet()
	final := newClient()
	defer final.Close()
	for _, row := range rows {
		deadline := time.Now().Add(60 * time.Second)
		for {
			rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			_, err := final.Read(rctx, "t", row, tablet.ReadOptions{})
			cancel()
			if err == nil {
				break
			}
			if time.Now().After(deadline) || ctx.Err() != nil {
				rep.Lost = append(rep.Lost, fmt.Sprintf("%s: %v\n%s", row, err, describeAssignments(c)))
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
	}

	ops := hist.Operations()
	rep.Operations = len(ops)
	for _, op := range ops {
		if op.Err != nil && strings.Contains(op.Err.Error(), "was handed key") && len(rep.Anomalies) < 5 {
			rep.Anomalies = append(rep.Anomalies, fmt.Sprintf("%s %q: %v", map[client.Kind]string{client.KindRead: "read", client.KindMutate: "mutate"}[op.Kind], op.Row, op.Err))
		}
		switch {
		case op.Kind == client.KindRead && op.Err != nil:
			rep.Reads++
			rep.ReadErrors++
		case op.Kind == client.KindRead:
			rep.Reads++
		case op.Err == nil:
			rep.Acked++
		case op.Definite:
			rep.Refused++
		default:
			rep.Ambiguous++
		}
	}
	close(repairStop)
	repairDone.Wait()
	rep.Nemesis = sv.actions()
	rep.Faults = map[string]int{}
	for _, e := range fc.Events() {
		rep.Faults[e.Kind]++
	}
	rep.Result = linearize.Check(ops, "f", "q", 30*time.Second)
	return rep, nil
}

// workload issues operations until stop is closed. Register rows take writes,
// deletes and reads; counter rows take increments and reads.
func workload(ctx context.Context, cl *client.Client, rng *rand.Rand, id int, cfg Config, stop <-chan struct{}) {
	for n := 0; ; n++ {
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		default:
		}
		octx, cancel := context.WithTimeout(ctx, 8*time.Second)
		if rng.Intn(cfg.Registers+cfg.Counters) < cfg.Registers {
			row := fmt.Sprintf("reg%02d", rng.Intn(cfg.Registers))
			switch p := rng.Intn(100); {
			case p < 45:
				cl.Mutate(octx, "t", row, []tablet.Mutation{tablet.Set("f", "q", []byte(fmt.Sprintf("c%d-%d-%s", id, n, pad(rng))))})
			case p < 50:
				cl.Mutate(octx, "t", row, []tablet.Mutation{tablet.DeleteColumn("f", "q")})
			default:
				cl.Read(octx, "t", row, tablet.ReadOptions{})
			}
		} else {
			row := fmt.Sprintf("ctr%02d", rng.Intn(cfg.Counters))
			if rng.Intn(2) == 0 {
				cl.Mutate(octx, "t", row, []tablet.Mutation{tablet.Increment("f", "q", 1)})
			} else {
				cl.Read(octx, "t", row, tablet.ReadOptions{})
			}
		}
		cancel()
	}
}

// pad makes values big enough that the tablets flush and split during a run.
func pad(rng *rand.Rand) string { return strings.Repeat("x", 100+rng.Intn(300)) }

// supervisor stands in for the cluster manager the paper relies on: it starts
// a replacement for every tablet server or master that has been killed or has
// lost its lock service session, since neither rejoins on its own.
type supervisor struct {
	c       *cluster.Cluster
	ctx     context.Context
	masters int

	mu    sync.Mutex
	deadS map[*tabletserver.Server]bool
	deadM map[*master.Master]bool
	notes []string
}

func newSupervisor(ctx context.Context, c *cluster.Cluster, masters int) *supervisor {
	return &supervisor{c: c, ctx: ctx, masters: masters,
		deadS: map[*tabletserver.Server]bool{}, deadM: map[*master.Master]bool{}}
}

func (sv *supervisor) note(format string, args ...any) {
	sv.notes = append(sv.notes, fmt.Sprintf(format, args...))
}

func (sv *supervisor) actions() []string {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	return append([]string(nil), sv.notes...)
}

func closed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// liveServers returns the servers that have not been killed or lost their lease.
func (sv *supervisor) liveServers() []*tabletserver.Server {
	var out []*tabletserver.Server
	for _, s := range sv.c.Servers {
		if !sv.deadS[s] && !closed(s.Lost()) {
			out = append(out, s)
		}
	}
	return out
}

func (sv *supervisor) killServer(rng *rand.Rand) {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	live := sv.liveServers()
	if len(live) == 0 {
		return
	}
	victim := live[rng.Intn(len(live))]
	sv.note("kill server %s", victim.ID())
	victim.Crash()
	sv.deadS[victim] = true
}

func (sv *supervisor) killMaster() {
	sv.mu.Lock()
	defer sv.mu.Unlock()
	m := sv.c.ActiveMaster()
	if m == nil {
		return
	}
	sv.note("kill master")
	m.Crash()
	sv.deadM[m] = true
}

// repair replaces what is dead. It runs until stop is closed.
func (sv *supervisor) repair(stop <-chan struct{}, servers int) {
	for {
		select {
		case <-stop:
			return
		case <-sv.ctx.Done():
			return
		case <-time.After(100 * time.Millisecond):
		}
		sv.mu.Lock()
		for _, s := range sv.c.Servers {
			if !sv.deadS[s] && closed(s.Lost()) {
				sv.note("server %s lost its lease", s.ID())
				s.Crash()
				sv.deadS[s] = true
			}
		}
		for len(sv.liveServers()) < servers {
			if _, err := sv.c.StartServer(sv.ctx, serverMod); err != nil {
				sv.note("replacement server failed to start: %v", err)
				break
			}
			sv.note("started a replacement server")
		}
		live := 0
		for _, m := range sv.c.Masters {
			if sv.deadM[m] {
				continue
			}
			if closed(m.Lost()) {
				sv.note("master %s lost its lease", m.ID())
				m.Crash()
				sv.deadM[m] = true
				continue
			}
			live++
		}
		for ; live < sv.masters; live++ {
			if _, err := sv.c.StartMaster(sv.ctx, nil); err != nil {
				sv.note("replacement master failed to start: %v", err)
				break
			}
			sv.note("started a replacement master")
		}
		sv.mu.Unlock()
	}
}

type nemesis struct {
	c   *cluster.Cluster
	fc  *faults.Controller
	sv  *supervisor
	rng *rand.Rand
	cfg Config
	ctx context.Context
}

func (n *nemesis) note(format string, args ...any) {
	n.sv.mu.Lock()
	n.sv.note(format, args...)
	n.sv.mu.Unlock()
}

func (n *nemesis) pause(lo, hi time.Duration) {
	time.Sleep(lo + time.Duration(n.rng.Int63n(int64(hi-lo))))
}

func (n *nemesis) run(until time.Time) {
	for time.Now().Before(until) && n.ctx.Err() == nil {
		n.pause(150*time.Millisecond, 600*time.Millisecond)
		switch what := n.cfg.Nemesis[n.rng.Intn(len(n.cfg.Nemesis))]; what {
		case KillServer:
			n.sv.killServer(n.rng)
		case KillMaster:
			n.sv.killMaster()
		case PartitionLock:
			n.partitionLock()
		case NetFaults:
			n.note("network faults")
			n.fc.SetNet(faults.NetFaults{DropRequest: 0.08, DropResponse: 0.12, MaxDelay: 40 * time.Millisecond, DelayProb: 0.3})
			n.pause(500*time.Millisecond, 1500*time.Millisecond)
			n.fc.SetNet(faults.NetFaults{})
		case DiskFaults:
			n.note("disk faults")
			n.fc.SetDisk(faults.DiskFaults{SlowSync: 150 * time.Millisecond, SlowProb: 0.1, CorruptRead: 0.02,
				Match: func(name string) bool { return !strings.HasPrefix(name, "meta") }})
			n.pause(500*time.Millisecond, 1500*time.Millisecond)
			n.fc.SetDisk(faults.DiskFaults{})
		case TornWrite:
			n.note("torn log write")
			n.fc.ArmTear("logs/", -1)
		}
	}
}

func serverMod(cfg *tabletserver.Config) { serverConfig(cfg) }

// partitionLock isolates one member of the lock service's Raft group for a while.
func (n *nemesis) partitionLock() {
	raft := n.c.LockCluster()
	if raft == nil {
		return
	}
	i := n.rng.Intn(len(raft.Nodes()))
	n.note("partition lock node %d", i)
	raft.Partition(i)
	n.pause(600*time.Millisecond, 2*time.Second)
	raft.Heal()
}

// heal undoes whatever the nemesis left broken.
func (n *nemesis) heal() {
	if raft := n.c.LockCluster(); raft != nil {
		raft.Heal()
	}
}

// describeAssignments says where the active master thinks each tablet is.
func describeAssignments(c *cluster.Cluster) string {
	m := c.ActiveMaster()
	if m == nil {
		return "no active master"
	}
	var b strings.Builder
	for _, a := range m.Assignments() {
		fmt.Fprintf(&b, "  %s [%q,%q) on %q\n", a.Table, a.Start, a.End, a.Server)
	}
	return b.String()
}
