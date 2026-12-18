package cluster

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
)

// readModifyWrite is the loop a client runs for an atomic update: read the cell,
// compute the new value, write it if the cell is still the one that was read.
func readModifyWrite(t *testing.T, c *Cluster, row string, f func(old string) string) (retries int) {
	t.Helper()
	for {
		cs, err := c.Client.Read(bg(), "webtable", row, tablet.ReadOptions{})
		if err != nil {
			t.Error(err)
			return
		}
		old, ts := "", int64(0)
		if len(cs) > 0 {
			old, ts = string(cs[0].Value), cs[0].Key.Timestamp
		}
		_, applied, err := c.Client.MutateIf(bg(), "webtable", row,
			[]tablet.Check{{Family: "anchor", Qualifier: "q", Timestamp: ts}},
			set(row, "anchor", "q", f(old)))
		if err != nil {
			t.Error(err)
			return
		}
		if applied {
			return
		}
		retries++
	}
}

func TestMutateIfTurnsReadModifyWriteIntoATransaction(t *testing.T) {
	c := start(t, Options{Servers: 2})
	newWebtable(t, c)
	const workers, each = 8, 25
	var wg sync.WaitGroup
	var retries atomic.Int64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				retries.Add(int64(readModifyWrite(t, c, "counter", func(old string) string {
					n := 0
					fmt.Sscanf(old, "%d", &n)
					return fmt.Sprint(n + 1)
				})))
			}
		}()
	}
	wg.Wait()
	cs, err := c.Client.Read(bg(), "webtable", "counter", tablet.ReadOptions{})
	if err != nil || len(cs) != 1 || string(cs[0].Value) != fmt.Sprint(workers*each) {
		t.Fatalf("counter = %v, %v; want %d", cs, err, workers*each)
	}
	if retries.Load() == 0 {
		t.Error("no check ever failed, so the workers never contended")
	}
	t.Logf("%d updates, %d lost races retried", workers*each, retries.Load())
}

func TestMutateIfChecksMissingAndStaleCells(t *testing.T) {
	c := start(t, Options{Servers: 1})
	newWebtable(t, c)
	check := func(ts int64) []tablet.Check {
		return []tablet.Check{{Family: "anchor", Qualifier: "q", Timestamp: ts}}
	}
	if _, ok, err := c.Client.MutateIf(bg(), "webtable", "r", check(7), set("r", "anchor", "q", "x")); err != nil || ok {
		t.Fatalf("check on a cell that does not exist: applied=%v err=%v", ok, err)
	}
	ts, ok, err := c.Client.MutateIf(bg(), "webtable", "r", check(0), set("r", "anchor", "q", "first"))
	if err != nil || !ok {
		t.Fatalf("create-if-absent: applied=%v err=%v", ok, err)
	}
	if _, ok, _ := c.Client.MutateIf(bg(), "webtable", "r", check(0), set("r", "anchor", "q", "again")); ok {
		t.Error("create-if-absent applied twice")
	}
	if _, ok, _ := c.Client.MutateIf(bg(), "webtable", "r", check(ts+1), set("r", "anchor", "q", "stale")); ok {
		t.Error("a check on the wrong timestamp applied")
	}
	if _, ok, err := c.Client.MutateIf(bg(), "webtable", "r", check(ts), []tablet.Mutation{tablet.DeleteColumn("anchor", "q")}); err != nil || !ok {
		t.Fatalf("delete with a matching check: %v %v", ok, err)
	}
	if _, ok, _ := c.Client.MutateIf(bg(), "webtable", "r", check(0), set("r", "anchor", "q", "reborn")); !ok {
		t.Error("a deleted column should count as absent")
	}
}
