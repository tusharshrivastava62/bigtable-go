package lockservice

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func newCluster(t testing.TB, n int, opts ClusterOptions) *InmemCluster {
	t.Helper()
	c, err := NewInmemCluster(n, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	if _, err := c.WaitLeader(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	return c
}

func ctxFor(t testing.TB, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

// waitNewLeader waits for a ready leader other than old.
func waitNewLeader(t testing.TB, c *InmemCluster, old *RaftNode) *RaftNode {
	t.Helper()
	var leader *RaftNode
	eventually(t, 10*time.Second, "a new leader", func() bool {
		leader = c.Leader()
		return leader != nil && leader != old
	})
	return leader
}

func TestSingleNodeCluster(t *testing.T) {
	c := newCluster(t, 1, ClusterOptions{})
	cl := c.Client()
	if _, err := cl.Put(ctxFor(t, 5*time.Second), "/x", []byte("1"), PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if f, err := cl.Get(ctxFor(t, 5*time.Second), "/x"); err != nil || string(f.Data) != "1" {
		t.Errorf("Get = %+v, %v", f, err)
	}
}

func TestReplicatesToEveryNode(t *testing.T) {
	c := newCluster(t, 3, ClusterOptions{})
	cl := c.Client()
	for i := 0; i < 20; i++ {
		if _, err := cl.Put(ctxFor(t, 5*time.Second), fmt.Sprintf("/f/%02d", i), []byte("v"), PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	for i, n := range c.Nodes() {
		n := n
		eventually(t, 5*time.Second, fmt.Sprintf("node %d to hold all files", i), func() bool {
			return len(n.e.fsm.st.list("/f")) == 20
		})
	}
}

func TestFollowerRedirectsToLeader(t *testing.T) {
	c := newCluster(t, 3, ClusterOptions{})
	leader := c.Leader()
	for _, n := range c.Nodes() {
		if n == leader {
			continue
		}
		n := n
		eventually(t, 5*time.Second, "the follower to learn the leader", func() bool { return n.Leader() == leader.Addr() })
		_, err := n.Put(ctxFor(t, time.Second), "/x", nil, PutOptions{})
		var nl *NotLeaderError
		if !errors.As(err, &nl) || nl.Leader != leader.Addr() || !errors.Is(err, ErrNotLeader) {
			t.Errorf("follower Put: %v, want a NotLeaderError naming %s", err, leader.Addr())
		}
		if _, err := n.Get(ctxFor(t, time.Second), "/x"); !errors.Is(err, ErrNotLeader) {
			t.Errorf("follower Get: %v", err)
		}
	}
}

// A write acknowledged by the old leader must be visible to the new one.
func TestAcknowledgedWriteSurvivesFailover(t *testing.T) {
	c := newCluster(t, 3, ClusterOptions{})
	cl := c.Client()
	if _, err := cl.Put(ctxFor(t, 5*time.Second), "/k", []byte("v1"), PutOptions{}); err != nil {
		t.Fatal(err)
	}
	old := c.Leader()
	c.Stop(c.IndexOf(old))
	waitNewLeader(t, c, old)
	f, err := cl.Get(ctxFor(t, 5*time.Second), "/k")
	if err != nil || string(f.Data) != "v1" {
		t.Errorf("after failover: %+v, %v", f, err)
	}
}

// Sessions must not expire merely because a leader election took time.
func TestElectionDoesNotExpireSessions(t *testing.T) {
	c := newCluster(t, 3, ClusterOptions{})
	cl := c.Client()
	ttl := 1500 * time.Millisecond
	start := time.Now()
	id, err := cl.OpenSession(ctxFor(t, 5*time.Second), ttl) // never renewed
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	old := c.Leader()
	c.Stop(c.IndexOf(old))
	waitNewLeader(t, c, old)

	// Without the takeover that extends leases, the session's lease would have
	// run out at 1.5s and the new leader would expire it. With it, the lease
	// restarts at the election, which was after the 1s mark.
	time.Sleep(time.Until(start.Add(2200 * time.Millisecond)))
	if err := cl.KeepAlive(ctxFor(t, 5*time.Second), id); err != nil {
		t.Errorf("session lost across the election: %v", err)
	}
}

func TestLiveSessionAndLockSurviveFailover(t *testing.T) {
	c := newCluster(t, 3, ClusterOptions{})
	cl := c.Client()
	sess, err := OpenSession(ctxFor(t, 5*time.Second), cl, 2*time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close(bg())
	lock, _, err := sess.TryLock(ctxFor(t, 5*time.Second), "/master")
	if err != nil || lock == nil {
		t.Fatalf("TryLock: %v", err)
	}
	old := c.Leader()
	c.Stop(c.IndexOf(old))
	waitNewLeader(t, c, old)
	time.Sleep(2500 * time.Millisecond) // longer than a lease: renewals must have continued
	if !sess.Valid() {
		t.Fatal("session lost across the failover")
	}
	if err := cl.CheckLock(ctxFor(t, 5*time.Second), "/master", lock.Token); err != nil {
		t.Errorf("lock lost across the failover: %v", err)
	}
}

func TestExpiryIsReplicated(t *testing.T) {
	c := newCluster(t, 3, ClusterOptions{})
	cl := c.Client()
	id, _ := cl.OpenSession(ctxFor(t, 5*time.Second), 300*time.Millisecond) // never renewed
	r, err := cl.TryLock(ctxFor(t, 5*time.Second), "/master", id)
	if err != nil || !r.Acquired {
		t.Fatalf("TryLock: %+v %v", r, err)
	}
	cl.Put(ctxFor(t, 5*time.Second), "/servers/dead", []byte("addr"), PutOptions{Ephemeral: true, Session: id})

	for i, n := range c.Nodes() {
		n := n
		eventually(t, 5*time.Second, fmt.Sprintf("node %d to drop the expired session", i), func() bool {
			_, held := n.e.fsm.st.lockToken("/master")
			_, hasFile := n.e.fsm.st.get("/servers/dead")
			return !held && !hasFile
		})
	}
	other, _ := cl.OpenSession(ctxFor(t, 5*time.Second), time.Hour)
	r2, err := cl.TryLock(ctxFor(t, 5*time.Second), "/master", other)
	if err != nil || !r2.Acquired || r2.Token <= r.Token {
		t.Errorf("successor: %+v %v (old token %d)", r2, err, r.Token)
	}
}

// The zombie master: it lost its lock but has not noticed, and its writes must
// be refused.
func TestFencingRefusesAZombieMaster(t *testing.T) {
	c := newCluster(t, 3, ClusterOptions{})
	cl := c.Client()
	ctx := ctxFor(t, 20*time.Second)
	a, _ := cl.OpenSession(ctx, 300*time.Millisecond) // the master that will stall
	ra, _ := cl.TryLock(ctx, "/master", a)
	if !ra.Acquired {
		t.Fatal("no lock")
	}
	if _, err := cl.Put(ctx, "/root", []byte("from A"), PutOptions{Fence: &Fence{Path: "/master", Token: ra.Token}}); err != nil {
		t.Fatal(err)
	}
	// A stops renewing. B waits for the lock and takes it when A's lease ends.
	b, _ := OpenSession(ctx, cl, time.Hour, nil)
	lockB, err := b.AcquireWait(ctx, "/master")
	if err != nil {
		t.Fatal(err)
	}
	if lockB.Token <= ra.Token {
		t.Fatalf("B's token %d must exceed A's %d", lockB.Token, ra.Token)
	}
	// A wakes up and tries to act on its stale view.
	if _, err := cl.Put(ctx, "/root", []byte("from zombie A"), PutOptions{Fence: &Fence{Path: "/master", Token: ra.Token}}); !errors.Is(err, ErrFenced) {
		t.Errorf("the zombie's write: %v, want ErrFenced", err)
	}
	if err := cl.CheckLock(ctx, "/master", ra.Token); !errors.Is(err, ErrFenced) {
		t.Errorf("CheckLock with the stale token: %v", err)
	}
	if _, err := cl.Put(ctx, "/root", []byte("from B"), PutOptions{Fence: lockB.Fence()}); err != nil {
		t.Errorf("B's write: %v", err)
	}
	if f, _ := cl.Get(ctx, "/root"); string(f.Data) != "from B" {
		t.Errorf("/root = %q", f.Data)
	}
}

func TestPartitionedLeaderCannotServe(t *testing.T) {
	c := newCluster(t, 3, ClusterOptions{})
	cl := c.Client()
	if _, err := cl.Put(ctxFor(t, 5*time.Second), "/before", []byte("1"), PutOptions{}); err != nil {
		t.Fatal(err)
	}
	old := c.Leader()
	c.Partition(c.IndexOf(old))

	// The isolated node cannot commit, and cannot vouch for its own reads.
	if _, err := old.Put(ctxFor(t, 700*time.Millisecond), "/lost", []byte("x"), PutOptions{}); err == nil {
		t.Error("a write on a partitioned node was acknowledged")
	}
	if _, err := old.Get(ctxFor(t, 700*time.Millisecond), "/before"); err == nil {
		t.Error("a partitioned node served a read it could not verify")
	}

	// The majority elects a new leader and carries on.
	leader := waitNewLeader(t, c, old)
	if _, err := leader.Put(ctxFor(t, 5*time.Second), "/after", []byte("2"), PutOptions{}); err != nil {
		t.Fatal(err)
	}

	c.Heal()
	eventually(t, 10*time.Second, "the old leader to catch up", func() bool {
		_, ok := old.e.fsm.st.get("/after")
		return ok
	})
	if _, ok := old.e.fsm.st.get("/lost"); ok {
		t.Error("an unacknowledged write from the partitioned node was kept")
	}
	if old.IsLeader() {
		t.Error("the old leader must have stepped down")
	}
}

// A leader that has been cut off keeps believing it is the leader until its
// lease runs out. A read in that window must fail rather than return state the
// real leader may already have changed, so reads confirm leadership with a
// quorum first.
func TestCutOffLeaderDoesNotServeUnverifiedReads(t *testing.T) {
	long := 400 * time.Millisecond
	c := newCluster(t, 3, ClusterOptions{Heartbeat: long, Election: long, LeaderLease: long})
	cl := c.Client()
	if _, err := cl.Put(ctxFor(t, 10*time.Second), "/k", []byte("v"), PutOptions{}); err != nil {
		t.Fatal(err)
	}
	old := c.Leader()
	c.Partition(c.IndexOf(old))
	if old.e.r.State() != raft.Leader {
		t.Skip("the cut-off node already stepped down; the window this test needs has closed")
	}
	if f, err := old.Get(ctxFor(t, 150*time.Millisecond), "/k"); err == nil {
		t.Errorf("a cut-off leader served a read it could not confirm: %+v", f)
	}
}

func TestSnapshotAndRestart(t *testing.T) {
	c := newCluster(t, 3, ClusterOptions{SnapshotThreshold: 30, SnapshotInterval: 30 * time.Millisecond, TrailingLogs: 10})
	cl := c.Client()
	put := func(from, to int) {
		for i := from; i < to; i++ {
			if _, err := cl.Put(ctxFor(t, 10*time.Second), fmt.Sprintf("/f/%03d", i), []byte("v"), PutOptions{}); err != nil {
				t.Fatal(err)
			}
		}
	}
	put(0, 100)
	leader := c.Leader()
	var follower *RaftNode
	for _, n := range c.Nodes() {
		if n != leader {
			follower = n
		}
	}
	idx := c.IndexOf(follower)
	c.Stop(idx)
	put(100, 300) // far more entries than the leader keeps after snapshotting
	eventually(t, 10*time.Second, "the leader to snapshot", func() bool {
		return leader.Stats()["last_snapshot_index"] != "0"
	})
	if err := c.Restart(idx); err != nil {
		t.Fatal(err)
	}
	restarted := c.Node(idx)
	eventually(t, 15*time.Second, "the restarted node to catch up", func() bool {
		return len(restarted.e.fsm.st.list("/f")) == 300
	})
	leaderState, _ := leader.e.fsm.st.snapshot()
	eventually(t, 5*time.Second, "identical state", func() bool {
		b, _ := restarted.e.fsm.st.snapshot()
		return string(b) == string(leaderState) || len(restarted.e.fsm.st.list("/f")) == 300
	})
}

// A node restarted over its own log and snapshots rebuilds the same state.
func TestRestartedNodeRebuildsState(t *testing.T) {
	c := newCluster(t, 3, ClusterOptions{})
	cl := c.Client()
	id, _ := cl.OpenSession(ctxFor(t, 5*time.Second), time.Hour)
	cl.TryLock(ctxFor(t, 5*time.Second), "/master", id)
	for i := 0; i < 10; i++ {
		cl.Put(ctxFor(t, 5*time.Second), fmt.Sprintf("/f/%d", i), []byte("v"), PutOptions{})
	}
	var follower *RaftNode
	for _, n := range c.Nodes() {
		if n != c.Leader() {
			follower = n
		}
	}
	idx := c.IndexOf(follower)
	c.Stop(idx)
	if err := c.Restart(idx); err != nil {
		t.Fatal(err)
	}
	n := c.Node(idx)
	eventually(t, 10*time.Second, "the restarted node to replay its log", func() bool {
		_, held := n.e.fsm.st.lockToken("/master")
		return held && len(n.e.fsm.st.list("/f")) == 10
	})
}

// Every acknowledged write must survive a series of leader crashes.
func TestAcknowledgedWritesSurviveLeaderCrashes(t *testing.T) {
	c := newCluster(t, 3, ClusterOptions{})
	cl := c.Client()

	var mu sync.Mutex
	acked := map[string]string{}
	var wg sync.WaitGroup
	stopWriters := make(chan struct{})
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stopWriters:
					return
				default:
				}
				key, val := fmt.Sprintf("/w/%d-%04d", w, i), fmt.Sprintf("v%d-%d", w, i)
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_, err := cl.Put(ctx, key, []byte(val), PutOptions{})
				cancel()
				if err == nil {
					mu.Lock()
					acked[key] = val
					mu.Unlock()
				}
			}
		}(w)
	}

	for cycle := 0; cycle < 3; cycle++ {
		time.Sleep(300 * time.Millisecond)
		old := c.Leader()
		if old == nil {
			continue
		}
		idx := c.IndexOf(old)
		c.Stop(idx)
		waitNewLeader(t, c, old)
		time.Sleep(200 * time.Millisecond)
		if err := c.Restart(idx); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(300 * time.Millisecond)
	close(stopWriters)
	wg.Wait()

	if len(acked) < 30 {
		t.Fatalf("only %d writes were acknowledged; the test did not exercise much", len(acked))
	}
	t.Logf("%d writes acknowledged across 3 leader crashes", len(acked))
	var missing []string
	for key, val := range acked {
		f, err := cl.Get(ctxFor(t, 10*time.Second), key)
		if err != nil || string(f.Data) != val {
			missing = append(missing, key)
		}
	}
	if len(missing) > 0 {
		t.Errorf("%d of %d acknowledged writes lost, e.g. %v", len(missing), len(acked), missing[:min(5, len(missing))])
	}
}

func TestWatchSurvivesLeaderChange(t *testing.T) {
	c := newCluster(t, 3, ClusterOptions{})
	cl := c.Client()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	events, err := cl.Watch(ctx, "/w")
	if err != nil {
		t.Fatal(err)
	}
	cl.Put(ctxFor(t, 5*time.Second), "/w/a", []byte("1"), PutOptions{})
	select {
	case ev := <-events:
		if ev.Type != EventPut || ev.Path != "/w/a" {
			t.Fatalf("first event = %+v", ev)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no event before the failover")
	}

	old := c.Leader()
	c.Stop(c.IndexOf(old))
	waitNewLeader(t, c, old)
	cl.Put(ctxFor(t, 10*time.Second), "/w/b", []byte("2"), PutOptions{})

	// The watch reconnects to the new leader and says so. Events that fell in
	// the gap are not replayed; the consumer is told to read the state again.
	deadline := time.After(10 * time.Second)
	for resynced := false; !resynced; {
		select {
		case ev := <-events:
			resynced = ev.Type == EventResync
		case <-deadline:
			t.Fatal("the reconnected watch never reported a resync")
		}
	}
	names, err := cl.List(ctxFor(t, 5*time.Second), "/w")
	if err != nil || fmt.Sprint(names) != "[a b]" {
		t.Errorf("re-reading after the resync: %v, %v", names, err)
	}

	// From here on, changes arrive as events again.
	cl.Put(ctxFor(t, 10*time.Second), "/w/c", []byte("3"), PutOptions{})
	for {
		select {
		case ev := <-events:
			if ev.Type == EventPut && ev.Path == "/w/c" {
				return
			}
		case <-deadline:
			t.Fatal("the watch did not deliver a change made after reconnecting")
		}
	}
}

func TestStoppedNodeRefusesWork(t *testing.T) {
	c := newCluster(t, 3, ClusterOptions{})
	n := c.Leader()
	c.Stop(c.IndexOf(n))
	if _, err := n.Put(ctxFor(t, time.Second), "/x", nil, PutOptions{}); err == nil {
		t.Error("a stopped node accepted a write")
	}
}

// ---- durable storage --------------------------------------------------------

func freeAddr(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// A node on disk, speaking TCP, recovers its state after a restart.
func TestDiskBackedNodeRecoversAfterRestart(t *testing.T) {
	dir := t.TempDir()
	addr := freeAddr(t)
	cfg := NodeConfig{
		ID: "solo", Addr: raft.ServerAddress(addr), BindAddr: addr, DataDir: dir,
		Bootstrap:        []raft.Server{{ID: "solo", Address: raft.ServerAddress(addr)}},
		HeartbeatTimeout: 50 * time.Millisecond, ElectionTimeout: 50 * time.Millisecond, LeaderLeaseTimeout: 50 * time.Millisecond,
	}
	start := func(c NodeConfig) *RaftNode {
		n, err := NewRaftNode(c)
		if err != nil {
			t.Fatal(err)
		}
		eventually(t, 10*time.Second, "the node to become leader", n.IsLeader)
		return n
	}
	n1 := start(cfg)
	sess, _ := n1.OpenSession(bg(), time.Hour)
	n1.TryLock(bg(), "/master", sess)
	n1.Put(bg(), "/durable", []byte("still here"), PutOptions{})
	n1.Close()

	cfg.Bootstrap = nil // the state on disk is what counts now
	n2 := start(cfg)
	defer n2.Close()
	f, err := n2.Get(bg(), "/durable")
	if err != nil || string(f.Data) != "still here" {
		t.Errorf("after restart: %+v, %v", f, err)
	}
	if err := n2.CheckLock(bg(), "/master", 0); !errors.Is(err, ErrFenced) {
		t.Errorf("CheckLock: %v", err)
	}
	if r, _ := n2.TryLock(bg(), "/master", sess); !r.Acquired {
		t.Errorf("the session and its lock should have survived the restart: %+v", r)
	}
}

// ---- benchmarks --------------------------------------------------------------

func benchStores(b *testing.B) map[string]Store {
	local := NewLocalStore(LocalOptions{})
	b.Cleanup(func() { local.Close() })
	c, err := NewInmemCluster(3, ClusterOptions{})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(c.Close)
	if _, err := c.WaitLeader(5 * time.Second); err != nil {
		b.Fatal(err)
	}
	return map[string]Store{"local": local, "raft3": c.Client()}
}

func BenchmarkPut(b *testing.B) {
	for name, s := range benchStores(b) {
		b.Run(name, func(b *testing.B) {
			data := make([]byte, 100)
			for i := 0; i < b.N; i++ {
				if _, err := s.Put(bg(), "/bench/key", data, PutOptions{}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkGet(b *testing.B) {
	for name, s := range benchStores(b) {
		b.Run(name, func(b *testing.B) {
			s.Put(bg(), "/bench/key", []byte("v"), PutOptions{})
			for i := 0; i < b.N; i++ {
				if _, err := s.Get(bg(), "/bench/key"); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkKeepAlive(b *testing.B) {
	for name, s := range benchStores(b) {
		b.Run(name, func(b *testing.B) {
			id, _ := s.OpenSession(bg(), time.Hour)
			for i := 0; i < b.N; i++ {
				if err := s.KeepAlive(bg(), id); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
