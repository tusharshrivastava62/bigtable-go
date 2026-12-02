package tabletserver_test

import (
	"context"
	"testing"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/cluster"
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
