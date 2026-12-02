package master_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/cluster"
	"github.com/tusharshrivastava62/bigtable-go/internal/commitlog"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
	"github.com/tusharshrivastava62/bigtable-go/internal/tabletserver"
)

// manySegments makes each server's commit log roll over every few KB, so a dead
// server leaves a log of many segments to sort.
func manySegments(cfg *tabletserver.Config) { cfg.CommitLog = commitlog.Options{SegmentSize: 6 << 10} }

func hostOf(c *cluster.Cluster, table, row string) *tabletserver.Server {
	for _, s := range c.Servers {
		if s.Tablet(table, row) != nil {
			return s
		}
	}
	return nil
}

// writeRows writes n rows of about 300 bytes and returns what was written.
func writeRows(t *testing.T, c *cluster.Cluster, table string, from, to int) map[string]string {
	t.Helper()
	ctx := ctxFor(t, 60*time.Second)
	want := map[string]string{}
	pad := strings.Repeat("p", 250)
	for i := from; i < to; i++ {
		row, v := rowName(i), fmt.Sprintf("%s-%d", pad, i)
		if _, err := c.Client.Mutate(ctx, table, row, setCell("anchor", "q", v)); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
		want[row] = v
	}
	return want
}

func verify(t *testing.T, c *cluster.Cluster, table string, want map[string]string, when string) {
	t.Helper()
	ctx := ctxFor(t, 60*time.Second)
	missing := 0
	for row, v := range want {
		cs, err := c.Client.Read(ctx, table, row, tablet.ReadOptions{})
		if err != nil || len(cs) != 1 || string(cs[0].Value) != v {
			missing++
		}
	}
	if missing != 0 {
		t.Errorf("%s: %d of %d rows missing or wrong", when, missing, len(want))
	}
}

// When a server dies the master has its log sorted, in parallel by the surviving
// servers, and the recovering tablet reads only its own slice.
func TestRecoveryUsesSortedLogsSortedInParallel(t *testing.T) {
	c := start(t, cluster.Options{Servers: 4, Server: manySegments})
	ctx := ctxFor(t, 60*time.Second)
	if err := c.CreateTable(ctx, "t", families, nil); err != nil {
		t.Fatal(err)
	}
	want := writeRows(t, c, "t", 0, 400)
	victim := hostOf(c, "t", "")
	segs, _ := commitlog.ListSegments(c.FS, victim.LogDir())
	if len(segs) < 8 {
		t.Fatalf("the victim's log has only %d segments; the test needs several per server", len(segs))
	}
	m := c.ActiveMaster()
	victim.Crash()
	eventually(t, 20*time.Second, "the tablet to be recovered", func() bool {
		return len(m.RecoveryEvents()) > 0
	})
	verify(t, c, "t", want, "after recovery")

	if m.Stats.LogsSorted.Load() != 1 {
		t.Errorf("logs sorted = %d, want 1", m.Stats.LogsSorted.Load())
	}
	total, workers := int64(0), 0
	for _, s := range c.Servers {
		if s == victim {
			continue
		}
		total += s.SortedSegments()
		if s.SortedSegments() > 0 {
			workers++
		}
	}
	if total != int64(len(segs)) {
		t.Errorf("servers sorted %d segments, the log has %d", total, len(segs))
	}
	if workers != 3 {
		t.Errorf("the sorting was done by %d servers, want all 3 survivors", workers)
	}
	if !commitlog.IsSorted(c.FS, victim.LogDir()) {
		t.Error("the dead server's log is not marked sorted")
	}
	ev := m.RecoveryEvents()[0]
	if !ev.UsedSortedLogs {
		t.Error("the tablet read the whole log instead of its sorted slice")
	}
	t.Logf("sorted %d segments on %d servers in %v; replayed %d records in %v", total, workers, ev.SortDuration, ev.Replayed, ev.ReplayDuration)
}

// The recovery report says where the time went, for the benchmarks.
func TestRecoveryReportBreaksDownTheTime(t *testing.T) {
	c := start(t, cluster.Options{Servers: 3, Server: manySegments})
	ctx := ctxFor(t, 60*time.Second)
	c.CreateTable(ctx, "t", families, nil)
	writeRows(t, c, "t", 0, 200)
	victim := hostOf(c, "t", "")
	m := c.ActiveMaster()
	crashedAt := time.Now()
	victim.Crash()
	eventually(t, 20*time.Second, "a recovery event", func() bool { return len(m.RecoveryEvents()) > 0 })

	ev := m.RecoveryEvents()[0]
	if ev.DeadServer != victim.ID() || ev.Table != "t" {
		t.Errorf("event = %+v", ev)
	}
	if ev.DetectedAt.Before(crashedAt) || ev.CompletedAt.Before(ev.DetectedAt) {
		t.Errorf("times out of order: crash %v, detected %v, completed %v", crashedAt, ev.DetectedAt, ev.CompletedAt)
	}
	if ev.SortDuration <= 0 || ev.AssignDuration <= 0 || ev.ReplayDuration < 0 || ev.ReplayDuration > ev.AssignDuration {
		t.Errorf("durations do not add up: sort %v, assign %v, replay %v", ev.SortDuration, ev.AssignDuration, ev.ReplayDuration)
	}
	if ev.Replayed != 200 {
		t.Errorf("replayed %d records, want the 200 written", ev.Replayed)
	}
	if detect := ev.DetectedAt.Sub(crashedAt); detect > 5*time.Second {
		t.Errorf("took %v to notice the death", detect)
	}
}

// A server that stopped cleanly flushed everything, so there is nothing to
// replay and nothing worth sorting.
func TestNoSortingWhenNothingNeedsReplaying(t *testing.T) {
	c := start(t, cluster.Options{Servers: 3, Server: manySegments})
	ctx := ctxFor(t, 60*time.Second)
	c.CreateTable(ctx, "t", families, nil)
	want := writeRows(t, c, "t", 0, 100)
	victim := hostOf(c, "t", "")
	m := c.ActiveMaster()
	if err := victim.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	eventually(t, 20*time.Second, "the tablet to move", func() bool {
		for _, a := range m.Assignments() {
			if a.Table == "t" && a.Server != "" && a.Server != victim.ID() {
				return true
			}
		}
		return false
	})
	verify(t, c, "t", want, "after a clean stop")
	if n := m.Stats.LogsSorted.Load(); n != 0 {
		t.Errorf("sorted %d logs that held nothing unflushed", n)
	}
	if len(m.RecoveryEvents()) != 0 {
		t.Errorf("a clean stop produced recovery events: %+v", m.RecoveryEvents())
	}
}

// ---- log retention -------------------------------------------------------------------

func segmentCount(c *cluster.Cluster, s *tabletserver.Server) int {
	segs, _ := commitlog.ListSegments(c.FS, s.LogDir())
	return len(segs)
}

// Segments whose records every tablet has flushed are deleted; the rest stay, and
// a crash afterwards still loses nothing.
func TestTrimLogsKeepsWhatATabletStillNeeds(t *testing.T) {
	c := start(t, cluster.Options{Servers: 3, Server: manySegments})
	ctx := ctxFor(t, 60*time.Second)
	c.CreateTable(ctx, "t", families, nil)
	want := writeRows(t, c, "t", 0, 200)
	host := hostOf(c, "t", "")
	host.FlushTablets() // the first 200 are in SSTables
	more := writeRows(t, c, "t", 200, 300)
	for k, v := range more {
		want[k] = v
	}
	before := segmentCount(c, host)

	m := c.ActiveMaster()
	rep, err := m.TrimLogs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	after := segmentCount(c, host)
	if rep.SegmentsRemoved == 0 || after >= before {
		t.Fatalf("nothing trimmed: %+v (%d segments before, %d after)", rep, before, after)
	}
	t.Logf("trimmed %d of %d segments", rep.SegmentsRemoved, before)

	// The 100 unflushed rows are only in the log that remains. Crash and recover.
	host.Crash()
	eventually(t, 20*time.Second, "recovery", func() bool { return len(m.RecoveryEvents()) > 0 })
	verify(t, c, "t", want, "after trimming the log and then crashing")
	if ev := m.RecoveryEvents()[0]; ev.Replayed != 100 {
		t.Errorf("replayed %d records, want the 100 unflushed ones", ev.Replayed)
	}
}

// Once the tablets that recovered from a dead server's log have flushed, nothing
// needs that log and it is deleted, and tablets stop listing it.
func TestDeadServersLogIsRemovedOnceNothingNeedsIt(t *testing.T) {
	c := start(t, cluster.Options{Servers: 3, Server: manySegments})
	ctx := ctxFor(t, 60*time.Second)
	c.CreateTable(ctx, "t", families, nil)
	want := writeRows(t, c, "t", 0, 150)
	victim := hostOf(c, "t", "")
	m := c.ActiveMaster()
	deadDir := victim.LogDir()
	victim.Crash()
	eventually(t, 20*time.Second, "recovery", func() bool { return len(m.RecoveryEvents()) > 0 })

	// While the recovered data is only in memory, the log must stay.
	if rep, _ := m.TrimLogs(ctx); rep.LogsRemoved != 0 {
		t.Fatalf("removed the dead server's log while the recovered data was unflushed")
	}
	if segs, _ := commitlog.ListSegments(c.FS, deadDir); len(segs) == 0 {
		t.Fatal("the dead server's log is gone")
	}

	for _, s := range c.Servers {
		if s != victim {
			s.FlushTablets()
		}
	}
	rep, err := m.TrimLogs(ctx)
	if err != nil || rep.LogsRemoved != 1 {
		t.Fatalf("TrimLogs = %+v, %v; want the dead log removed", rep, err)
	}
	if segs, _ := commitlog.ListSegments(c.FS, deadDir); len(segs) != 0 {
		t.Errorf("segments of the dead log remain: %v", segs)
	}
	verify(t, c, "t", want, "after the dead log was removed")

	// The tablet's manifest forgets the log at its next flush.
	host := hostOf(c, "t", "")
	host.Tablet("t", "").Mutate("zz", []tablet.Mutation{tablet.Set("anchor", "q", []byte("x"))})
	host.FlushTablets()
	if _, listed := host.Tablet("t", "").Manifest().Redo[deadDir]; listed {
		t.Errorf("the manifest still lists the removed log: %v", host.Tablet("t", "").Manifest().Redo)
	}
}
