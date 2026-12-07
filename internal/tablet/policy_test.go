package tablet

import (
	"fmt"
	"math/rand"
	"testing"
)

func tables(sizes ...int64) PolicyState {
	var s PolicyState
	for i, b := range sizes {
		s.SSTables = append(s.SSTables, SSTInfo{Name: fmt.Sprint(i), Bytes: b})
	}
	return s
}

func TestSizeTieredPicksTheRunOfSimilarTables(t *testing.T) {
	p := SizeTieredPolicy{MemtableBytes: 1000}
	cases := []struct {
		name string
		st   PolicyState
		want Action
	}{
		{"nothing", tables(), Action{}},
		{"too few", tables(10, 10, 10), Action{}},
		{"four small", tables(10, 10, 11, 12), Action{Kind: ActionMerge, Lo: 0, Hi: 4}},
		{"small ones above a large one", tables(10, 10, 10, 10, 400), Action{Kind: ActionMerge, Lo: 0, Hi: 4}},
		{"similar run in the middle", tables(10, 90, 100, 110, 120, 900), Action{Kind: ActionMerge, Lo: 1, Hi: 5}},
		{"spread too wide", tables(10, 30, 90, 270, 810), Action{}},
		{"capped at MaxMerge", tables(10, 10, 10, 10, 10, 10, 10, 10, 10, 10), Action{Kind: ActionMerge, Lo: 0, Hi: 8}},
	}
	for _, c := range cases {
		if got := p.Pick(c.st); got != c.want {
			t.Errorf("%s: %+v, want %+v", c.name, got, c.want)
		}
	}
	full := tables(10)
	full.MemtableBytes = 1000
	if got := p.Pick(full); got.Kind != ActionMinor {
		t.Errorf("full memtable: %+v", got)
	}
}

// Writes, overwrites and deletes under each policy must read back as a plain
// map would, however the SSTables are merged underneath.
func TestPoliciesPreserveWhatWasWritten(t *testing.T) {
	for name, pol := range map[string]Policy{
		"paper":       PaperPolicy{MemtableBytes: 4 << 10, MaxSSTables: 3, MergeWidth: 2},
		"size-tiered": SizeTieredPolicy{MemtableBytes: 4 << 10, MinMerge: 3},
		"flush-only":  FlushOnlyPolicy{MemtableBytes: 4 << 10},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, func(o *Options) { o.Policy, o.AutoCompact, o.MemtableBytes = pol, true, 4<<10 })
			model := map[string]string{}
			rng := rand.New(rand.NewSource(7))
			for i := 0; i < 4000; i++ {
				row := fmt.Sprintf("r%03d", rng.Intn(150))
				if rng.Intn(6) == 0 {
					e.mutate(row, DeleteRow())
					delete(model, row)
				} else {
					v := fmt.Sprintf("v%d-%s", i, row)
					e.mutate(row, Set("f", "q", []byte(v)))
					model[row] = v
				}
			}
			for row := 0; row < 150; row++ {
				k := fmt.Sprintf("r%03d", row)
				want := ""
				if v, ok := model[k]; ok {
					want = "f:q@"
					got := e.read(k, ReadOptions{})
					if len(got) <= len(want) || got[len(got)-len(v):] != v {
						t.Fatalf("%s: %q, want value %q", k, got, v)
					}
					continue
				}
				if got := e.read(k, ReadOptions{}); got != "" {
					t.Fatalf("%s should be deleted, read %q", k, got)
				}
			}
			t.Logf("%d SSTables, %d merges", len(e.tab.SSTables()), e.tab.Stats.MergeCompacts.Load())
		})
	}
}

// A merge of SSTables that are not the newest must leave the memtable and the
// newer SSTables alone and keep every version in order.
func TestMergingTheMiddleOfTheStack(t *testing.T) {
	e := newEnv(t, nil)
	for i := 0; i < 5; i++ {
		e.mutate("a", Set("f", "q", []byte(fmt.Sprint("v", i))))
		e.mutate(fmt.Sprint("row", i), Set("f", "q", []byte("x")))
		if err := e.tab.MinorCompaction(); err != nil {
			t.Fatal(err)
		}
	}
	e.mutate("a", Set("f", "q", []byte("in-memory")))
	if n := len(e.tab.SSTables()); n != 5 {
		t.Fatalf("%d SSTables", n)
	}
	if err := e.tab.MergingCompaction(2, 4); err != nil {
		t.Fatal(err)
	}
	if n := len(e.tab.SSTables()); n != 4 {
		t.Errorf("%d SSTables after merging two of five", n)
	}
	if e.tab.MemtableSize() == 0 {
		t.Error("the memtable was flushed by a merge that should not include it")
	}
	if got := e.read("a", ReadOptions{MaxVersions: AllVersions}); got == "" || got[len(got)-len("v0"):] != "v0" {
		t.Errorf("history of a: %q", got)
	}
	if got := e.read("a", ReadOptions{}); got[len(got)-len("in-memory"):] != "in-memory" {
		t.Errorf("newest value of a: %q", got)
	}
	e.reopen()
	if got := e.read("row3", ReadOptions{}); got == "" {
		t.Error("row3 lost after reopen")
	}
}
