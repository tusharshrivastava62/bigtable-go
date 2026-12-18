package tablet

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
)

// Reads move past old versions, request markers and unwanted columns with
// seeks. Whatever they skip, the answer must be what reading everything and
// filtering by hand gives, with deletes, versions, markers and flushes mixed.
func TestSkippingReadsMatchAFullRead(t *testing.T) { checkSkippingReads(t, 3, 1500) }

// FuzzSkippingReads runs the same check over generated histories.
func FuzzSkippingReads(f *testing.F) {
	f.Add(int64(3), uint16(300))
	f.Add(int64(77), uint16(900))
	f.Fuzz(func(t *testing.T, seed int64, ops uint16) { checkSkippingReads(t, seed, int(ops%1200)+1) })
}

func checkSkippingReads(t *testing.T, seed int64, ops int) {
	e := newEnv(t, nil)
	history := map[string][]string{}
	rng := rand.New(rand.NewSource(seed))
	fams := []string{"f", "g", "anchor"}
	quals := []string{"", "a", "b", "c", "d", "e"}
	rows := []string{"r1", "r2", "r3"}
	for i := 0; i < ops; i++ {
		row := rows[rng.Intn(len(rows))]
		fam, q := fams[rng.Intn(len(fams))], quals[rng.Intn(len(quals))]
		var m Mutation
		switch n := rng.Intn(40); {
		case n == 0:
			m = DeleteRow()
		case n < 5:
			m = DeleteFamily(fam)
		case n < 8:
			m = DeleteColumn(fam, q)
		default:
			m = Set(fam, q, []byte(fmt.Sprint(i)))
		}
		history[row] = append(history[row], fmt.Sprintf("%d: %s %s:%s", i, [...]string{"set", "delrow", "delfam", "delcol"}[kindOf(m)], fam, q))
		if rng.Intn(2) == 0 {
			if _, _, err := e.tab.MutateWithID(row, []Mutation{m}, fmt.Sprintf("req-%d", i)); err != nil {
				t.Fatal(err)
			}
		} else {
			e.mutate(row, m)
		}
		if i%250 == 249 || i%97 == 96 {
			if err := e.tab.MinorCompaction(); err != nil {
				t.Fatal(err)
			}
		}
	}
	filters := [][]ColumnFilter{
		nil,
		{{Family: "f", Qualifier: "b"}},
		{{Family: "g", Qualifier: "e"}, {Family: "f", Qualifier: "a"}},
		{{Family: "anchor", AnyQualifier: true}},
		{{Family: "f", AnyQualifier: true}, {Family: "g", Qualifier: "c"}},
		{{Family: "zzz", Qualifier: "x"}},
		{{Family: "f", Qualifier: ""}, {Family: "anchor", Qualifier: "d"}},
		{{Family: InternalFamily, Qualifier: "req-7"}},
	}
	for _, row := range rows {
		for _, mv := range []int{0, 1, 2, 5, AllVersions} {
			for fi, cols := range filters {
				if len(cols) == 1 && cols[0].Family == InternalFamily {
					continue // internal reads are tested through request IDs
				}
				got, err := e.tab.Read(row, ReadOptions{Columns: cols, MaxVersions: mv})
				if err != nil {
					t.Fatal(err)
				}
				all, err := e.tab.Read(row, ReadOptions{MaxVersions: AllVersions})
				if err != nil {
					t.Fatal(err)
				}
				want := filterByHand(all, cols, mv)
				if dump(got) != dump(want) {
					t.Fatalf("row %s versions %d filter %d:\n got %s\nwant %s\nfull: %s\nops on the row:\n%s", row, mv, fi, dump(got), dump(want), dump(all), strings.Join(history[row], "\n"))
				}
			}
		}
	}
}

func filterByHand(all []cell.Cell, cols []ColumnFilter, maxVersions int) []cell.Cell {
	switch {
	case maxVersions == 0:
		maxVersions = 1
	case maxVersions == AllVersions:
		maxVersions = 1 << 30
	}
	o := ReadOptions{Columns: cols}
	var out []cell.Cell
	seen := map[[2]string]int{}
	for _, c := range all {
		if !o.matchesColumn(c.Key.Family, c.Key.Qualifier) {
			continue
		}
		k := [2]string{c.Key.Family, c.Key.Qualifier}
		if seen[k] >= maxVersions {
			continue
		}
		seen[k]++
		out = append(out, c)
	}
	sort.SliceStable(out, func(i, j int) bool { return cell.Compare(out[i].Key, out[j].Key) < 0 })
	return out
}

// A row that many requests have written holds a marker for each. Reading it
// must not cost a decode of every marker.
func TestReadsOfAHotRowDoNotWalkItsMarkers(t *testing.T) {
	e := newEnv(t, nil)
	const n = 3000
	for i := 0; i < n; i++ {
		if _, _, err := e.tab.MutateWithID("hot", []Mutation{Set("f", "q", []byte(fmt.Sprint(i)))}, fmt.Sprintf("req-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	cs, err := e.tab.Read("hot", ReadOptions{})
	if err != nil || len(cs) != 1 || string(cs[0].Value) != fmt.Sprint(n-1) {
		t.Fatalf("read: %v %v", cs, err)
	}
	// A retry is still recognized, wherever its marker sits among the others.
	if _, dup, err := e.tab.MutateWithID("hot", []Mutation{Set("f", "q", []byte("again"))}, "req-1500"); err != nil || !dup {
		t.Errorf("retry of req-1500: duplicate=%v err=%v", dup, err)
	}
	if _, dup, _ := e.tab.MutateWithID("hot", []Mutation{Set("f", "q", []byte("new"))}, "req-new"); dup {
		t.Error("a new request ID was taken for a duplicate")
	}
	allocs := testing.AllocsPerRun(20, func() {
		if _, err := e.tab.Read("hot", ReadOptions{}); err != nil {
			t.Fatal(err)
		}
	})
	// Walking 3,000 markers and 3,000 old versions costs tens of thousands of
	// allocations; skipping them costs a few hundred.
	if allocs > 1500 {
		t.Errorf("a read of the hot row made %.0f allocations", allocs)
	}
	t.Logf("%.0f allocations per read of a row with %d versions and %d markers", allocs, n, n)
}

func kindOf(m Mutation) int {
	switch m.Op {
	case OpDeleteRow:
		return 1
	case OpDeleteFamily:
		return 2
	case OpDeleteColumn:
		return 3
	}
	return 0
}
