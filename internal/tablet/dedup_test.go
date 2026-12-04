package tablet

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
)

func counter(t *testing.T, tb *Tablet, row string) int64 {
	t.Helper()
	cs, err := tb.Read(row, ReadOptions{Columns: []ColumnFilter{{Family: "f", Qualifier: "n"}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(cs) == 0 {
		return 0
	}
	v, err := DecodeCounter(cs[0].Value)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestMutateWithIDAppliesOnce(t *testing.T) {
	e := newEnv(t, nil)
	inc := []Mutation{Increment("f", "n", 5)}
	ts1, dup1, err := e.tab.MutateWithID("r", inc, "req-1")
	if err != nil || dup1 {
		t.Fatalf("first attempt: dup=%v err=%v", dup1, err)
	}
	ts2, dup2, err := e.tab.MutateWithID("r", inc, "req-1")
	if err != nil || !dup2 {
		t.Fatalf("retry: dup=%v err=%v; want it recognized", dup2, err)
	}
	if ts2 != ts1 {
		t.Errorf("a retry returned timestamp %d, the original was %d", ts2, ts1)
	}
	if got := counter(t, e.tab, "r"); got != 5 {
		t.Errorf("counter = %d after a retried increment, want 5", got)
	}
	// A different ID is a different mutation.
	if _, dup, _ := e.tab.MutateWithID("r", inc, "req-2"); dup {
		t.Error("a new request ID was treated as a duplicate")
	}
	if got := counter(t, e.tab, "r"); got != 10 {
		t.Errorf("counter = %d, want 10", got)
	}
	// The same ID on another row is another mutation: IDs are per row.
	if _, dup, _ := e.tab.MutateWithID("other", inc, "req-1"); dup {
		t.Error("an ID used on one row suppressed a mutation to another")
	}
	if e.tab.Stats.Duplicates.Load() != 1 {
		t.Errorf("duplicates = %d", e.tab.Stats.Duplicates.Load())
	}
	// Without an ID nothing is recorded or suppressed.
	e.tab.Mutate("plain", inc)
	e.tab.Mutate("plain", inc)
	if got := counter(t, e.tab, "plain"); got != 10 {
		t.Errorf("unidentified mutations: counter = %d, want 10", got)
	}
}

// A blind write retried after another writer's write must not undo it. That is
// why plain sets need IDs too.
func TestRetriedBlindWriteDoesNotRevertALaterWrite(t *testing.T) {
	e := newEnv(t, nil)
	e.tab.MutateWithID("r", []Mutation{Set("f", "v", b("one"))}, "a-1")
	e.tab.MutateWithID("r", []Mutation{Set("f", "v", b("two"))}, "b-1")
	e.tab.MutateWithID("r", []Mutation{Set("f", "v", b("one"))}, "a-1") // the retry of the first
	if got := e.read("r", ReadOptions{}); got[len(got)-3:] != "two" {
		t.Errorf("a retried write reverted a later one: %s", got)
	}
}

func TestConcurrentRetriesOfOneRequestApplyOnce(t *testing.T) {
	e := newEnv(t, nil)
	var wg sync.WaitGroup
	var applied, dups sync.Map
	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, dup, err := e.tab.MutateWithID("r", []Mutation{Increment("f", "n", 1)}, "same")
			if err != nil {
				t.Error(err)
				return
			}
			if dup {
				dups.Store(i, true)
			} else {
				applied.Store(i, true)
			}
		}(i)
	}
	wg.Wait()
	n := 0
	applied.Range(func(_, _ any) bool { n++; return true })
	if n != 1 {
		t.Errorf("%d attempts applied the same request", n)
	}
	if got := counter(t, e.tab, "r"); got != 1 {
		t.Errorf("counter = %d, want 1", got)
	}
}

func TestDedupSurvivesCrashAndReplay(t *testing.T) {
	e := newEnv(t, nil)
	inc := []Mutation{Increment("f", "n", 7)}
	ts, _, _ := e.tab.MutateWithID("r", inc, "req-1")
	e.reopen() // the memtable is lost; the marker comes back with the data
	ts2, dup, err := e.tab.MutateWithID("r", inc, "req-1")
	if err != nil || !dup || ts2 != ts {
		t.Fatalf("retry after a crash: ts=%d dup=%v err=%v (original ts %d)", ts2, dup, err, ts)
	}
	if got := counter(t, e.tab, "r"); got != 7 {
		t.Errorf("counter = %d, want 7", got)
	}
}

func TestDedupSurvivesFlushAndMajorCompaction(t *testing.T) {
	e := newEnv(t, nil)
	inc := []Mutation{Increment("f", "n", 3)}
	e.tab.MutateWithID("r", inc, "req-1")
	for _, step := range []func() error{e.tab.MinorCompaction, e.tab.MajorCompaction} {
		if err := step(); err != nil {
			t.Fatal(err)
		}
		if _, dup, _ := e.tab.MutateWithID("r", inc, "req-1"); !dup {
			t.Fatal("the marker was lost in a compaction")
		}
	}
	e.reopen()
	if _, dup, _ := e.tab.MutateWithID("r", inc, "req-1"); !dup {
		t.Fatal("the marker was lost across a restart")
	}
	if got := counter(t, e.tab, "r"); got != 3 {
		t.Errorf("counter = %d, want 3", got)
	}
}

// The marker is the tablet's business: clients cannot see it or write to its
// family.
func TestDedupMarkersAreInvisibleAndReserved(t *testing.T) {
	e := newEnv(t, nil)
	e.tab.MutateWithID("r", []Mutation{Set("f", "q", b("v"))}, "req-1")
	if got := e.read("r", all); got != "f:q@"+fmt.Sprint(firstTs(t, e))+"=v" {
		t.Errorf("a read shows the marker: %s", got)
	}
	var seen []string
	e.tab.Scan("", "", all, 0, func(c cell.Cell) bool { seen = append(seen, c.Key.Family); return true })
	if len(seen) != 1 || seen[0] != "f" {
		t.Errorf("a scan shows families %v", seen)
	}
	if got := e.read("r", ReadOptions{MaxVersions: AllVersions, Columns: []ColumnFilter{{Family: InternalFamily, AnyQualifier: true}}}); got != "" {
		t.Errorf("asking for the internal family returned %q", got)
	}
	if _, err := e.tab.Mutate("r", []Mutation{Set(InternalFamily, "req-2", b("x"))}); !errors.Is(err, ErrUnknownFamily) {
		t.Errorf("writing the internal family: %v", err)
	}
	if _, err := e.tab.Mutate("r", []Mutation{DeleteFamily(InternalFamily)}); !errors.Is(err, ErrUnknownFamily) {
		t.Errorf("deleting the internal family: %v", err)
	}
	// A row delete does not remove the marker, so a retry after it is still seen.
	e.tab.Mutate("r", []Mutation{DeleteRow()})
	if _, dup, _ := e.tab.MutateWithID("r", []Mutation{Set("f", "q", b("v"))}, "req-1"); !dup {
		t.Error("a row delete erased the record of an applied request")
	}
}

func firstTs(t *testing.T, e *env) int64 {
	cs, _ := e.tab.Read("r", all)
	return cs[0].Key.Timestamp
}

func TestDedupRecordExpiresAfterTheWindow(t *testing.T) {
	e := newEnv(t, func(o *Options) { o.DedupWindow = 10 * time.Minute })
	inc := []Mutation{Increment("f", "n", 1)}
	e.tab.MutateWithID("r", inc, "req-1")
	e.clock.Advance(9 * time.Minute)
	if _, dup, _ := e.tab.MutateWithID("r", inc, "req-1"); !dup {
		t.Fatal("the record expired early")
	}
	e.clock.Advance(2 * time.Minute) // 11 minutes since it was written
	if _, dup, _ := e.tab.MutateWithID("r", inc, "req-1"); dup {
		t.Error("the record outlived the window; they would never be collected")
	}
	// Compaction drops the expired marker.
	e.tab.MinorCompaction()
	e.tab.MajorCompaction()
	for _, name := range e.tab.SSTables() {
		for _, k := range sstableKeys(t, e, name) {
			if k.Family == InternalFamily && k.Timestamp < e.clock.Now().UnixMicro()-int64(10*time.Minute/time.Microsecond) {
				t.Errorf("an expired marker survived a major compaction: %+v", k)
			}
		}
	}
}

// The marker moves with the tablet: a retry that reaches the tablet's new server
// is still recognized.
func TestDedupSurvivesAMoveToAnotherServer(t *testing.T) {
	e := newMoveEnv(t)
	e.on("logs/A", "", "")
	inc := []Mutation{Increment("f", "n", 4)}
	e.tab.MutateWithID("r", inc, "req-1")
	e.stop() // A dies with the write only in its log

	e.on("logs/B", "", "") // recovered from A's log
	if _, dup, _ := e.tab.MutateWithID("r", inc, "req-1"); !dup {
		t.Fatal("a retry that reached the new server after a recovery was applied again")
	}
	if got := counter(t, e.tab, "r"); got != 4 {
		t.Errorf("counter = %d, want 4", got)
	}
	e.tab.MinorCompaction()
	e.stop()
	e.on("logs/C", "", "") // and after a flush and another move
	if _, dup, _ := e.tab.MutateWithID("r", inc, "req-1"); !dup {
		t.Fatal("the marker did not survive a flush and a second move")
	}
}
