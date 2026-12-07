package master_test

import (
	"testing"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/client"
	"github.com/tusharshrivastava62/bigtable-go/internal/cluster"
	"github.com/tusharshrivastava62/bigtable-go/internal/commitlog"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
	"github.com/tusharshrivastava62/bigtable-go/internal/tabletserver"
)

// hostExcept finds the server serving the table's tablet, ignoring the ones given.
func hostExcept(c *cluster.Cluster, table string, not ...*tabletserver.Server) *tabletserver.Server {
next:
	for _, s := range c.Servers {
		for _, n := range not {
			if s == n {
				continue next
			}
		}
		if s.Tablet(table, "") != nil {
			return s
		}
	}
	return nil
}

// A server that has lost its lease can still have a request in flight. Say it is
// stopped, by a long pause or a slow disk, between checking that it may serve and
// appending to its commit log. By the time it continues the master has given its
// tablet to another server, which replayed the log and is taking writes. The late
// append lands in a log nobody is reading, and the client is told the write did
// not succeed. It must not come back later: if the new owner fails and the log is
// replayed again, a write the client was told had failed would appear, behind
// writes that were acknowledged after it.
func TestWriteAppendedByAZombieAfterRecoveryIsNeverReplayed(t *testing.T) {
	c := start(t, cluster.Options{Servers: 3})
	ctx := ctxFor(t, 90*time.Second)
	if err := c.CreateTable(ctx, "t", families, nil); err != nil {
		t.Fatal(err)
	}
	want := writeRows(t, c, "t", 0, 50)
	zombie := hostOf(c, "t", "")
	m := c.ActiveMaster()

	const lateRow = "zzz-late"
	entered, release := make(chan struct{}), make(chan struct{})
	zombie.HookBeforeMutate(func(row string) {
		if row == lateRow {
			close(entered)
			<-release
		}
	})
	once := client.New(c.Lock, client.Options{MaxAttempts: 1, AttemptTimeout: 60 * time.Second})
	defer once.Close()
	lateDone := make(chan error, 1)
	go func() {
		_, err := once.Mutate(ctx, "t", lateRow, setCell("anchor", "q", "late"))
		lateDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the late write never reached the server")
	}

	// The server loses its lease while the request is inside it.
	logDir := zombie.LogDir()
	crashed := make(chan struct{})
	go func() { zombie.Crash(); close(crashed) }()
	eventually(t, 30*time.Second, "the tablet to be recovered elsewhere", func() bool {
		return hostExcept(c, "t", zombie) != nil && len(m.RecoveryEvents()) > 0
	})
	more := writeRows(t, c, "t", 50, 100)
	for k, v := range more {
		want[k] = v
	}
	before, err := commitlog.MaxSeq(c.FS, logDir)
	if err != nil {
		t.Fatal(err)
	}

	// The paused request carries on and appends to the dead server's log.
	close(release)
	select {
	case err := <-lateDone:
		if err == nil {
			t.Fatal("the write was acknowledged by a server that had lost its lease")
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the late write never returned")
	}
	<-crashed
	if after, _ := commitlog.MaxSeq(c.FS, logDir); after <= before {
		t.Fatalf("the late append did not reach the log (max %d -> %d), so the test proves nothing", before, after)
	}

	// Now the new owner dies too, and the tablet is recovered once more.
	owner := hostExcept(c, "t", zombie)
	events := len(m.RecoveryEvents())
	owner.Crash()
	eventually(t, 30*time.Second, "the second recovery", func() bool {
		h := hostExcept(c, "t", zombie, owner)
		return h != nil && len(m.RecoveryEvents()) > events
	})
	verify(t, c, "t", want, "after the second recovery")
	cs, err := c.Client.Read(ctx, "t", lateRow, tablet.ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(cs) != 0 {
		t.Errorf("a write that was refused came back after recovery: %q", cs[0].Value)
	}
}
