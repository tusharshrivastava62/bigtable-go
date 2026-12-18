package memtable

import (
	"bytes"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
)

func put(row, fam, qual string, ts int64, val string) cell.Cell {
	return cell.Cell{
		Key:   cell.Key{Row: row, Family: fam, Qualifier: qual, Timestamp: ts, Kind: cell.KindPut},
		Value: []byte(val),
	}
}

func scan(m *Memtable) []cell.Cell {
	var out []cell.Cell
	it := m.NewIterator()
	for it.Seek(nil); it.Valid(); it.Next() {
		k, err := cell.DecodeKey(it.Key())
		if err != nil {
			panic(err)
		}
		out = append(out, cell.Cell{Key: k, Value: append([]byte(nil), it.Value()...)})
	}
	return out
}

func TestOrderedAcrossRows(t *testing.T) {
	m := New()
	for _, row := range []string{"com.cnn.www", "com.bbc", "org.apache", "com.cnn"} {
		if err := m.Apply(row, []cell.Cell{put(row, "contents", "", 5, row)}); err != nil {
			t.Fatal(err)
		}
	}
	var rows []string
	for _, c := range scan(m) {
		rows = append(rows, c.Key.Row)
	}
	want := []string{"com.bbc", "com.cnn", "com.cnn.www", "org.apache"}
	if fmt.Sprint(rows) != fmt.Sprint(want) {
		t.Errorf("rows = %v, want %v", rows, want)
	}
}

func TestVersionsAndColumnsOrder(t *testing.T) {
	m := New()
	m.Apply("r", []cell.Cell{
		put("r", "contents", "", 3, "v3"),
		put("r", "anchor", "cnnsi.com", 9, "CNN"),
		put("r", "contents", "", 6, "v6"),
	})
	m.Apply("r", []cell.Cell{put("r", "contents", "", 5, "v5")})
	var got []string
	for _, c := range scan(m) {
		got = append(got, fmt.Sprintf("%s:%s@%d", c.Key.Family, c.Key.Qualifier, c.Key.Timestamp))
	}
	want := "[anchor:cnnsi.com@9 contents:@6 contents:@5 contents:@3]"
	if fmt.Sprint(got) != want {
		t.Errorf("order = %v, want %s", got, want)
	}
}

func TestOverwriteSameKey(t *testing.T) {
	m := New()
	m.Apply("r", []cell.Cell{put("r", "f", "q", 1, "old")})
	m.Apply("r", []cell.Cell{put("r", "f", "q", 1, "new")})
	cs := scan(m)
	if len(cs) != 1 || string(cs[0].Value) != "new" {
		t.Errorf("cells = %+v", cs)
	}
	// Within one batch the later cell wins.
	m.Apply("s", []cell.Cell{put("s", "f", "q", 1, "a"), put("s", "f", "q", 1, "b")})
	for _, c := range scan(m) {
		if c.Key.Row == "s" && string(c.Value) != "b" {
			t.Errorf("later cell in a batch must win, got %q", c.Value)
		}
	}
}

func TestApplyDoesNotAliasCallerBuffers(t *testing.T) {
	m := New()
	v := []byte("hello")
	m.Apply("r", []cell.Cell{{Key: cell.Key{Row: "r", Family: "f", Kind: cell.KindPut, Timestamp: 1}, Value: v}})
	v[0] = 'J'
	if got := scan(m)[0].Value; string(got) != "hello" {
		t.Errorf("memtable shares the caller's buffer: %q", got)
	}
}

func TestApplyValidation(t *testing.T) {
	m := New()
	if err := m.Apply("r", []cell.Cell{put("other", "f", "q", 1, "x")}); err == nil {
		t.Error("cell for a different row must be rejected")
	}
	if err := m.Apply("r", []cell.Cell{put("r", "", "q", 1, "x")}); err == nil {
		t.Error("cell without a family must be rejected")
	}
	if !m.Empty() {
		t.Error("rejected writes must leave the memtable empty")
	}
}

func TestFreeze(t *testing.T) {
	m := New()
	m.Apply("r", []cell.Cell{put("r", "f", "q", 1, "x")})
	m.Freeze()
	if err := m.Apply("r", []cell.Cell{put("r", "f", "q", 2, "y")}); err != ErrFrozen {
		t.Errorf("err = %v, want ErrFrozen", err)
	}
	if !m.Frozen() || len(scan(m)) != 1 {
		t.Error("frozen memtable must stay readable and unchanged")
	}
}

func TestSizeAccounting(t *testing.T) {
	m := New()
	if m.ApproximateSize() != 0 || m.Len() != 0 {
		t.Fatal("new memtable should be empty")
	}
	m.Apply("r", []cell.Cell{put("r", "f", "q", 1, strings.Repeat("x", 1000))})
	s1 := m.ApproximateSize()
	if s1 < 1000 {
		t.Errorf("size %d should cover the value", s1)
	}
	m.Apply("r", []cell.Cell{put("r", "f", "q", 2, strings.Repeat("x", 1000))})
	if m.ApproximateSize() <= s1 || m.Len() != 2 {
		t.Errorf("size/len not growing: %d, %d", m.ApproximateSize(), m.Len())
	}
}

// A reader must never observe part of a multi-cell row mutation.
func TestRowMutationsAreAtomic(t *testing.T) {
	m := New()
	const cols = 8
	mutate := func(gen int) []cell.Cell {
		cs := make([]cell.Cell, cols)
		for c := range cs {
			cs[c] = put("hot", "f", fmt.Sprintf("q%d", c), 1, fmt.Sprintf("gen%d", gen))
		}
		return cs
	}
	m.Apply("hot", mutate(0))

	var stop atomic.Bool
	var torn atomic.Int64
	var wg sync.WaitGroup
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			it := m.NewIterator()
			for !stop.Load() {
				var seen string
				n := 0
				for it.Seek(cell.RowPrefix("hot")); it.Valid() && bytes.Compare(it.Key(), cell.RowEnd("hot")) < 0; it.Next() {
					v := string(it.Value())
					if n == 0 {
						seen = v
					} else if v != seen {
						torn.Add(1)
					}
					n++
				}
			}
		}()
	}
	for gen := 1; gen <= 20000; gen++ {
		if err := m.Apply("hot", mutate(gen)); err != nil {
			t.Fatal(err)
		}
	}
	stop.Store(true)
	wg.Wait()
	if torn.Load() != 0 {
		t.Errorf("readers saw %d partially applied row mutations", torn.Load())
	}
}

// Concurrent writers to different rows must not lose rows.
func TestConcurrentWriters(t *testing.T) {
	m := New()
	var wg sync.WaitGroup
	const writers, perWriter = 8, 500
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				row := fmt.Sprintf("w%d-%04d", w, i)
				m.Apply(row, []cell.Cell{put(row, "f", "q", 1, row)})
			}
		}(w)
	}
	wg.Wait()
	cs := scan(m)
	if len(cs) != writers*perWriter {
		t.Fatalf("got %d cells, want %d", len(cs), writers*perWriter)
	}
	if !sort.SliceIsSorted(cs, func(i, j int) bool { return cell.Compare(cs[i].Key, cs[j].Key) < 0 }) {
		t.Error("scan is not in key order")
	}
}

// The memtable must agree with a sorted-slice model for full scans and for
// seeks to arbitrary keys, including row prefixes and keys inside rows.
func TestModelBased(t *testing.T) {
	rnd := rand.New(rand.NewSource(42))
	m := New()
	model := map[string]string{}
	rows := []string{"", "a", "ab", "ab\x00", "abc", "b", "zz", "a\x00", "a\xff"}
	for op := 0; op < 3000; op++ {
		row := rows[rnd.Intn(len(rows))]
		var batch []cell.Cell
		for i := 0; i <= rnd.Intn(4); i++ {
			kind := []cell.Kind{cell.KindPut, cell.KindPut, cell.KindDeleteColumn}[rnd.Intn(3)]
			c := cell.Cell{
				Key: cell.Key{
					Row: row, Family: []string{"f", "g"}[rnd.Intn(2)],
					Qualifier: []string{"", "x", "y"}[rnd.Intn(3)],
					Timestamp: int64(rnd.Intn(4)), Kind: kind,
				},
				Value: []byte(fmt.Sprintf("v%d", op)),
			}
			batch = append(batch, c)
		}
		if err := m.Apply(row, batch); err != nil {
			t.Fatal(err)
		}
		for _, c := range batch {
			model[string(c.Key.Encode())] = string(c.Value)
		}
	}
	keys := make([]string, 0, len(model))
	for k := range model {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	it := m.NewIterator()
	i := 0
	for it.Seek(nil); it.Valid(); it.Next() {
		if i >= len(keys) || string(it.Key()) != keys[i] || string(it.Value()) != model[keys[i]] {
			t.Fatalf("full scan diverges from model at %d", i)
		}
		i++
	}
	if i != len(keys) {
		t.Fatalf("scan returned %d cells, model has %d", i, len(keys))
	}

	probes := [][]byte{{}, {0x00}, {0xff, 0xff}, []byte("a")}
	for _, r := range rows {
		probes = append(probes, cell.RowPrefix(r), cell.RowEnd(r))
	}
	for _, k := range keys {
		probes = append(probes, []byte(k), []byte(k[:len(k)/2]))
	}
	for _, p := range probes {
		want := sort.SearchStrings(keys, string(p))
		it.Seek(p)
		if want == len(keys) {
			if it.Valid() {
				t.Fatalf("Seek(%x) should be invalid", p)
			}
			continue
		}
		if !it.Valid() || string(it.Key()) != keys[want] {
			t.Fatalf("Seek(%x) = %x, want %x", p, it.Key(), keys[want])
		}
	}
}

func BenchmarkApplyDistinctRows(b *testing.B) {
	m := New()
	val := bytes.Repeat([]byte("x"), 1000)
	b.SetBytes(1000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		row := fmt.Sprintf("row%010d", i)
		m.Apply(row, []cell.Cell{{
			Key:   cell.Key{Row: row, Family: "f", Qualifier: "q", Timestamp: 1, Kind: cell.KindPut},
			Value: val,
		}})
	}
}

func BenchmarkConcurrentReadsDuringWrites(b *testing.B) {
	m := New()
	for i := 0; i < 10000; i++ {
		row := fmt.Sprintf("row%06d", i)
		m.Apply(row, []cell.Cell{put(row, "f", "q", 1, "x")})
	}
	var stop atomic.Bool
	go func() {
		for i := 0; !stop.Load(); i++ {
			row := fmt.Sprintf("row%06d", i%10000)
			m.Apply(row, []cell.Cell{put(row, "f", "q", int64(i), "y")})
		}
	}()
	b.RunParallel(func(pb *testing.PB) {
		it := m.NewIterator()
		rnd := rand.New(rand.NewSource(rand.Int63()))
		for pb.Next() {
			it.Seek(cell.RowPrefix(fmt.Sprintf("row%06d", rnd.Intn(10000))))
		}
	})
	stop.Store(true)
}

// The skip list should actually grow levels; a flat list would make every
// lookup linear.
func TestSkipListUsesMultipleLevels(t *testing.T) {
	m := New()
	for i := 0; i < 5000; i++ {
		row := fmt.Sprintf("row%06d", i)
		m.Apply(row, []cell.Cell{put(row, "f", "q", 1, "x")})
	}
	if h := m.height.Load(); h < 4 || h > maxHeight {
		t.Errorf("height = %d after 5000 rows, expected roughly log4(5000)", h)
	}
}

// A reader that seeks while a writer inserts rows must start at a key no lower
// than its target. The search used to read the successor of its last node a
// second time after the descent, and a row inserted in between, lower than the
// target, could come back.
func TestSeekNeverReturnsAKeyBelowItsTargetWhileRowsAreInserted(t *testing.T) {
	m := New()
	rows := make([]string, 4000)
	for i := range rows {
		rows[i] = fmt.Sprintf("row%06d", (i*7919)%100003) // scattered, so inserts land between existing rows
	}
	stop := make(chan struct{})
	var bad atomic.Value
	var wg sync.WaitGroup
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				target := cell.RowPrefix(fmt.Sprintf("row%06d", (n*104729+r*31)%100003))
				it := m.NewIterator()
				it.Seek(target)
				if it.Valid() && bytes.Compare(it.Key(), target) < 0 {
					bad.Store(fmt.Sprintf("Seek(%q) returned %q", target, it.Key()))
					return
				}
			}
		}(r)
	}
	for _, row := range rows {
		c := cell.Cell{Key: cell.Key{Row: row, Family: "f", Qualifier: "q", Timestamp: 1, Kind: cell.KindPut}, Value: []byte("v")}
		if err := m.Apply(row, []cell.Cell{c}); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
	if v := bad.Load(); v != nil {
		t.Fatal(v)
	}
}

// An iterator that seeks within its current row must keep the row as it first
// saw it, even if the row is rewritten in between.
func TestSeekWithinARowKeepsTheRowSnapshot(t *testing.T) {
	m := New()
	put := func(col, val string, ts int64) {
		k := cell.Key{Row: "r", Family: "f", Qualifier: col, Timestamp: ts, Kind: cell.KindPut}
		if err := m.Apply("r", []cell.Cell{{Key: k, Value: []byte(val)}}); err != nil {
			t.Fatal(err)
		}
	}
	put("a", "old-a", 1)
	put("b", "old-b", 1)
	it := m.NewIterator()
	it.Seek(nil)
	if string(it.Value()) != "old-a" {
		t.Fatalf("first value %q", it.Value())
	}
	put("b", "new-b", 2) // the row is rewritten while the read is under way
	it.Seek(cell.ColumnPrefix("r", "f", "b"))
	if !it.Valid() || string(it.Value()) != "old-b" {
		t.Errorf("after a seek inside the row the iterator returned %q, want the snapshot's old-b", it.Value())
	}
	// A seek past the end of the row moves on to the next row.
	m2 := New()
	m2.Apply("r", []cell.Cell{{Key: cell.Key{Row: "r", Family: "f", Qualifier: "a", Timestamp: 1, Kind: cell.KindPut}, Value: []byte("1")}})
	m2.Apply("s", []cell.Cell{{Key: cell.Key{Row: "s", Family: "f", Qualifier: "a", Timestamp: 1, Kind: cell.KindPut}, Value: []byte("2")}})
	it = m2.NewIterator()
	it.Seek(nil)
	it.Seek(cell.RowEnd("r"))
	if !it.Valid() || string(it.Value()) != "2" {
		t.Errorf("seek past the row: valid=%v", it.Valid())
	}
}

// A row that did not exist when the iterator first looked for it stays absent
// for that iterator, so a read that started before the row's first write never
// returns part of it.
func TestSeekKeepsAbsentRowAbsent(t *testing.T) {
	m := New()
	m.Apply("z", []cell.Cell{{Key: cell.Key{Row: "z", Family: "f", Qualifier: "a", Timestamp: 1, Kind: cell.KindPut}, Value: []byte("z")}})
	it := m.NewIterator()
	it.Seek(cell.RowPrefix("hot"))
	if !it.Valid() || string(it.Value()) != "z" {
		t.Fatalf("first look should land on the next row")
	}
	m.Apply("hot", []cell.Cell{{Key: cell.Key{Row: "hot", Family: "f", Qualifier: "b", Timestamp: 2, Kind: cell.KindPut}, Value: []byte("late")}})
	it.Seek(cell.ColumnPrefix("hot", "f", "b"))
	if !it.Valid() || string(it.Value()) != "z" {
		t.Errorf("a row written after the first look appeared: valid=%v", it.Valid())
	}
}
