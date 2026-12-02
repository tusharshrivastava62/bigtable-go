package tabletserver_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	"github.com/tusharshrivastava62/bigtable-go/internal/cluster"
	"github.com/tusharshrivastava62/bigtable-go/internal/sstable"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
	"github.com/tusharshrivastava62/bigtable-go/internal/tabletserver"
)

// A request that is already inside a tablet when it is unassigned must finish
// before the tablet's last flush. Otherwise the request could be applied after
// that flush, acknowledged, and then lost when the tablet closes: the new server
// would load the flushed SSTables and never see it, because the write is only in
// the old server's commit log.
func TestUnassignWaitsForRequestsInsideTheTablet(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c, err := cluster.Start(ctx, cluster.Options{Dir: t.TempDir(), Servers: 2, SessionTTL: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.CreateTable(ctx, "t", []cluster.FamilySpec{{Name: "f"}}, nil); err != nil {
		t.Fatal(err)
	}
	var from, to *tabletserver.Server
	for _, s := range c.Servers {
		if s.Tablet("t", "") != nil {
			from = s
		} else {
			to = s
		}
	}

	inside, release := make(chan struct{}), make(chan struct{})
	from.HookBeforeMutate(func(row string) {
		if row == "held" {
			close(inside)
			<-release
		}
	})
	reachedClose := make(chan struct{})
	from.HookBeforeClose(func() { close(reachedClose) })

	written := make(chan error, 1)
	go func() {
		_, err := c.Client.Mutate(ctx, "t", "held", []tablet.Mutation{tablet.Set("f", "q", []byte("v"))})
		written <- err
	}()
	<-inside

	moved := make(chan error, 1)
	go func() { moved <- c.MoveTablet(ctx, "t", "", "", to) }()

	select {
	case <-reachedClose:
		t.Fatal("the tablet was being closed while a write was still inside it")
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	if err := <-written; err != nil {
		t.Fatalf("the write that was inside the tablet: %v", err)
	}
	if err := <-moved; err != nil {
		t.Fatal(err)
	}
	from.HookBeforeMutate(nil)

	// The acknowledged write came along to the new server.
	cs, err := c.Client.Read(ctx, "t", "held", tablet.ReadOptions{})
	if err != nil || len(cs) != 1 || string(cs[0].Value) != "v" {
		t.Errorf("the acknowledged write after the move: %v, %v", cs, err)
	}
	if to.Tablet("t", "held") == nil {
		t.Error("the tablet did not move")
	}
}

// The split is committed by one METADATA row. If the server dies right after
// writing it, before loading either half, the master must be able to find both
// halves in METADATA and serve them, with nothing lost.
func TestCrashRightAfterASplitCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	c, err := cluster.Start(ctx, cluster.Options{
		Dir: t.TempDir(), Servers: 3, SessionTTL: 600 * time.Millisecond,
		Server: func(cfg *tabletserver.Config) { cfg.SSTable = sstable.WriterOptions{BlockSize: 512} },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.CreateTable(ctx, "t", []cluster.FamilySpec{{Name: "f"}}, nil); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{}
	val := strings.Repeat("v", 600)
	for i := 0; i < 120; i++ {
		row := fmt.Sprintf("r%04d", i)
		if _, err := c.Client.Mutate(ctx, "t", row, []tablet.Mutation{tablet.Set("f", "q", []byte(val+row))}); err != nil {
			t.Fatal(err)
		}
		want[row] = val + row
	}
	var host *tabletserver.Server
	for _, s := range c.Servers {
		if s.Tablet("t", "") != nil {
			host = s
		}
	}
	host.HookAfterSplitCommit(func() { host.Crash() })
	if split, err := host.Split(ctx, "t", ""); err == nil {
		t.Fatalf("Split = %v, nil; the server crashed before loading the halves", split)
	}

	m := c.ActiveMaster()
	eventually(t, 30*time.Second, "both halves to be assigned to live servers", func() bool {
		n := 0
		live := map[string]bool{}
		for _, id := range m.LiveServers() {
			live[id] = true
		}
		if live[host.ID()] {
			return false // the master has not yet noticed that the server is gone
		}
		for _, a := range m.Assignments() {
			if a.Table == "t" {
				n++
				if !live[a.Server] {
					return false
				}
			}
		}
		return n == 2
	})
	var starts []string
	for _, a := range m.Assignments() {
		if a.Table == "t" {
			starts = append(starts, a.Start+"|"+a.End)
		}
	}
	if len(starts) != 2 || !strings.HasPrefix(starts[0], "|") || !strings.HasSuffix(starts[1], "|") {
		t.Errorf("the two halves do not cover the table: %v", starts)
	}
	seen := map[string]int{}
	err = c.Client.Scan(ctx, "t", "", "", tablet.ReadOptions{}, 0, func(cl cell.Cell) bool {
		if string(cl.Value) != want[cl.Key.Row] {
			t.Errorf("row %s has the wrong value", cl.Key.Row)
		}
		seen[cl.Key.Row]++
		return true
	})
	if err != nil {
		t.Fatal(err)
	}
	for row := range want {
		if seen[row] != 1 {
			t.Fatalf("row %s appears %d times after the crash and recovery", row, seen[row])
		}
	}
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
