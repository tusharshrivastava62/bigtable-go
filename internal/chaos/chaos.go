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

	nem := &nemesis{c: c, fc: fc, rng: rand.New(rand.NewSource(cfg.Seed)), cfg: cfg, ctx: ctx, dead: map[*tabletserver.Server]bool{}}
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
	rep.Nemesis = nem.actions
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

type nemesis struct {
	c       *cluster.Cluster
	fc      *faults.Controller
	rng     *rand.Rand
	cfg     Config
	ctx     context.Context
	actions []string
	dead    map[*tabletserver.Server]bool
}

func (n *nemesis) note(format string, args ...any) {
	n.actions = append(n.actions, fmt.Sprintf(format, args...))
}

func (n *nemesis) pause(lo, hi time.Duration) {
	time.Sleep(lo + time.Duration(n.rng.Int63n(int64(hi-lo))))
}

func (n *nemesis) run(until time.Time) {
	for time.Now().Before(until) && n.ctx.Err() == nil {
		n.pause(150*time.Millisecond, 600*time.Millisecond)
		switch what := n.cfg.Nemesis[n.rng.Intn(len(n.cfg.Nemesis))]; what {
		case KillServer:
			n.killServer()
		case KillMaster:
			n.killMaster()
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

func (n *nemesis) liveServers() []*tabletserver.Server {
	var out []*tabletserver.Server
	for _, s := range n.c.Servers {
		if !n.dead[s] {
			out = append(out, s)
		}
	}
	return out
}

// killServer crashes a tablet server and starts another to replace it, so the
// cluster does not run out of servers.
func (n *nemesis) killServer() {
	servers := n.liveServers()
	if len(servers) == 0 {
		return
	}
	victim := servers[n.rng.Intn(len(servers))]
	n.note("kill server %s", victim.ID())
	victim.Crash()
	n.dead[victim] = true
	if _, err := n.c.StartServer(n.ctx, serverMod); err != nil {
		n.note("replacement server failed to start: %v", err)
	}
}

// killMaster crashes the active master; a standby takes over, and a new standby
// is started.
func (n *nemesis) killMaster() {
	m := n.c.ActiveMaster()
	if m == nil {
		return
	}
	n.note("kill master")
	m.Crash()
	if _, err := n.c.StartMaster(n.ctx, nil); err != nil {
		n.note("replacement master failed to start: %v", err)
	}
}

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
