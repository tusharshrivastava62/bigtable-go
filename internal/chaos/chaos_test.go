package chaos_test

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/client"
	"github.com/tusharshrivastava62/bigtable-go/internal/cluster"
	"github.com/tusharshrivastava62/bigtable-go/internal/faults"
	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
)

var families = []cluster.FamilySpec{{Name: "f", MaxVersions: 1}}

func ctxFor(t testing.TB, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func eventually(t testing.TB, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, what)
}

// start brings up a cluster whose file system and client are under the
// controller's control.
func start(t *testing.T, seed int64, mod func(*cluster.Options)) (*cluster.Cluster, *faults.Controller) {
	t.Helper()
	fc := faults.New(seed)
	opts := cluster.Options{
		Dir: t.TempDir(), Servers: 3, SessionTTL: 600 * time.Millisecond,
		WrapFS: func(fs gfs.FS) gfs.FS { return fc.WrapFS(fs) },
		Client: func(o *client.Options) { o.DialOptions = fc.DialOptions() },
	}
	if mod != nil {
		mod(&opts)
	}
	c, err := cluster.Start(ctxFor(t, 30*time.Second), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(fc.Report())
		}
	})
	return c, fc
}

func set(v string) []tablet.Mutation { return []tablet.Mutation{tablet.Set("f", "q", []byte(v))} }

func isTabletData(method string) bool {
	return strings.HasPrefix(method, "/bigtable.v1.TabletServer/") &&
		(strings.HasSuffix(method, "/Mutate") || strings.HasSuffix(method, "/Read"))
}

// Lost requests and lost answers must not change what a retried increment adds
// up to. An increment whose answer was dropped has been applied, and the retry
// must not apply it again.
func TestDroppedRequestsAndResponsesDoNotChangeACounter(t *testing.T) {
	c, fc := start(t, 11, nil)
	ctx := ctxFor(t, 90*time.Second)
	if err := c.CreateTable(ctx, "t", families, nil); err != nil {
		t.Fatal(err)
	}
	fc.SetNet(faults.NetFaults{DropRequest: 0.15, DropResponse: 0.25, MaxDelay: 5 * time.Millisecond, DelayProb: 0.2, Match: isTabletData})

	const n = 200
	acked := 0
	for i := 0; i < n; i++ {
		if _, err := c.Client.Mutate(ctx, "t", "counter", []tablet.Mutation{tablet.Increment("f", "q", 1)}); err == nil {
			acked++
		}
	}
	fc.Quiet()
	cs, err := c.Client.Read(ctx, "t", "counter", tablet.ReadOptions{})
	if err != nil || len(cs) != 1 {
		t.Fatalf("read: %v %v", cs, err)
	}
	got, _ := tablet.DecodeCounter(cs[0].Value)
	t.Logf("%d increments, %d acknowledged, counter %d; dropped %d requests and %d responses",
		n, acked, got, fc.Count("drop-request"), fc.Count("drop-response"))
	if fc.Count("drop-response") == 0 {
		t.Fatal("no response was dropped, so the test proves nothing")
	}
	if got < int64(acked) || got > n {
		t.Errorf("counter is %d with %d acknowledged out of %d sent", got, acked, n)
	}
	if acked == n && got != n {
		t.Errorf("every increment was acknowledged but the counter is %d, not %d", got, n)
	}
}

// A flipped bit in a table file must be caught by its checksum. A read may fail,
// but it may not return a value other than the one written.
func TestCorruptedTableReadsAreRefusedNotReturned(t *testing.T) {
	c, fc := start(t, 12, nil)
	ctx := ctxFor(t, 90*time.Second)
	if err := c.CreateTable(ctx, "t", families, nil); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{}
	for i := 0; i < 300; i++ {
		row, v := fmt.Sprintf("r%04d", i), strings.Repeat(fmt.Sprintf("%d,", i), 40)
		if _, err := c.Client.Mutate(ctx, "t", row, set(v)); err != nil {
			t.Fatal(err)
		}
		want[row] = v
	}
	for _, s := range c.Servers {
		if err := s.FlushTablets(); err != nil {
			t.Fatal(err)
		}
	}
	fc.SetDisk(faults.DiskFaults{CorruptRead: 0.5, Match: func(n string) bool { return strings.HasSuffix(n, ".sst") }})
	failed, ok := 0, 0
	for round := 0; round < 3; round++ {
		for row, v := range want {
			cs, err := c.Client.Read(ctx, "t", row, tablet.ReadOptions{})
			switch {
			case err != nil:
				failed++
			case len(cs) == 1 && bytes.Equal(cs[0].Value, []byte(v)):
				ok++
			default:
				t.Fatalf("row %s: wrong answer %.200v", row, cs)
			}
		}
	}
	t.Logf("%d reads correct, %d refused, %d bits flipped", ok, failed, fc.Count("corrupt-read"))
	if fc.Count("corrupt-read") == 0 {
		t.Fatal("nothing was corrupted, so the test proves nothing")
	}
	fc.Quiet()
	for row, v := range want {
		cs, err := c.Client.Read(ctx, "t", row, tablet.ReadOptions{})
		if err != nil || len(cs) != 1 || string(cs[0].Value) != v {
			t.Fatalf("row %s is wrong once the faults stop: %v %v", row, cs, err)
		}
	}
}

// A write torn in the middle of the commit log must not cost an acknowledged
// write. The server dies right after, as a machine would, and its tablets are
// recovered from what is on disk.
func TestTornCommitLogWriteLosesNothingAcknowledged(t *testing.T) {
	c, fc := start(t, 13, nil)
	ctx := ctxFor(t, 90*time.Second)
	if err := c.CreateTable(ctx, "t", families, nil); err != nil {
		t.Fatal(err)
	}
	acked := map[string]string{}
	var amu sync.Mutex
	write := func(i int) {
		row, v := fmt.Sprintf("r%04d", i), fmt.Sprintf("value-%d", i)
		if _, err := c.Client.Mutate(ctx, "t", row, set(v)); err == nil {
			amu.Lock()
			acked[row] = v
			amu.Unlock()
		}
	}
	for i := 0; i < 60; i++ {
		write(i)
	}
	fc.ArmTear("logs/", -1)
	var wg sync.WaitGroup
	for i := 60; i < 90; i++ {
		wg.Add(1)
		go func(i int) { defer wg.Done(); write(i) }(i)
	}
	wg.Wait()
	if fc.Count("torn-write") == 0 {
		t.Fatal("no write was torn, so the test proves nothing")
	}
	var host interface{ Crash() }
	for _, s := range c.Servers {
		if s.Tablet("t", "") != nil {
			host = s
		}
	}
	host.Crash()
	eventually(t, 30*time.Second, "the tablet to be served again", func() bool {
		_, err := c.Client.Read(ctx, "t", "r0000", tablet.ReadOptions{})
		return err == nil
	})
	for row, v := range acked {
		cs, err := c.Client.Read(ctx, "t", row, tablet.ReadOptions{})
		if err != nil || len(cs) != 1 || string(cs[0].Value) != v {
			t.Errorf("acknowledged write %s lost: %v %v", row, cs, err)
		}
	}
	t.Logf("%d of 90 writes acknowledged", len(acked))
}

// A slow disk makes writes slow, and may cost a server its lease, but must not
// lose a write that was acknowledged.
func TestSlowDiskLosesNothingAcknowledged(t *testing.T) {
	c, fc := start(t, 14, nil)
	ctx := ctxFor(t, 120*time.Second)
	if err := c.CreateTable(ctx, "t", families, nil); err != nil {
		t.Fatal(err)
	}
	fc.SetDisk(faults.DiskFaults{SlowSync: 400 * time.Millisecond, SlowProb: 0.3, Match: func(n string) bool { return strings.HasPrefix(n, "logs/") }})
	var mu sync.Mutex
	acked := map[string]string{}
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				row, v := fmt.Sprintf("w%d-%03d", w, i), fmt.Sprintf("v%d-%d", w, i)
				if _, err := c.Client.Mutate(ctx, "t", row, set(v)); err == nil {
					mu.Lock()
					acked[row] = v
					mu.Unlock()
				}
			}
		}(w)
	}
	wg.Wait()
	fc.Quiet()
	if fc.Count("slow-sync") == 0 {
		t.Fatal("no sync was slowed, so the test proves nothing")
	}
	for row, v := range acked {
		cs, err := c.Client.Read(ctx, "t", row, tablet.ReadOptions{})
		if err != nil || len(cs) != 1 || string(cs[0].Value) != v {
			t.Errorf("acknowledged write %s lost: %v %v", row, cs, err)
		}
	}
	t.Logf("%d of 160 writes acknowledged, %d syncs slowed", len(acked), fc.Count("slow-sync"))
}
