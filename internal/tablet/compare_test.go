package tablet

import (
	"fmt"
	"math/rand"
	"os"
	"testing"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/commitlog"
	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
	"github.com/tusharshrivastava62/bigtable-go/internal/sstable"
)

// TestCompareCompactionPolicies runs the same write-heavy workload under each
// policy and prints write amplification, SSTables per read and space. It takes
// a while, so it runs only with COMPARE_COMPACTION=1:
//
//	COMPARE_COMPACTION=1 go test ./internal/tablet -run CompareCompactionPolicies -v
func TestCompareCompactionPolicies(t *testing.T) {
	if os.Getenv("COMPARE_COMPACTION") == "" {
		t.Skip("set COMPARE_COMPACTION=1")
	}
	const (
		keys     = 40000
		writes   = 240000
		valueLen = 100
		mem      = 256 << 10
		reads    = 20000
	)
	policies := []struct {
		name string
		p    Policy
	}{
		{"flush-only", FlushOnlyPolicy{MemtableBytes: mem}},
		{"paper (merge newest 4 when >8)", PaperPolicy{MemtableBytes: mem}},
		{"paper (merge newest 2 when >2)", PaperPolicy{MemtableBytes: mem, MaxSSTables: 2, MergeWidth: 2}},
		{"size-tiered (4 of similar size)", SizeTieredPolicy{MemtableBytes: mem}},
		{"size-tiered (8 of similar size)", SizeTieredPolicy{MemtableBytes: mem, MinMerge: 8, MaxMerge: 16}},
	}
	fmt.Printf("%-34s %8s %8s %10s %10s %10s %9s\n", "policy", "tables", "max", "write amp", "blocks/get", "disk/live", "ms/write")
	for _, pc := range policies {
		fs, err := gfs.NewLocal(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		log, err := commitlog.Open(fs, "log", commitlog.Options{})
		if err != nil {
			t.Fatal(err)
		}
		tab, err := Open(Options{
			Table: "t", FS: fs, Dir: "tablets/t", Log: log, MemtableBytes: mem, Policy: pc.p, AutoCompact: true,
			SSTable:  sstable.WriterOptions{BlockSize: 4096},
			Families: map[string]FamilyPolicy{"f": {MaxVersions: 1}},
		})
		if err != nil {
			t.Fatal(err)
		}
		rng := rand.New(rand.NewSource(1))
		val := make([]byte, valueLen)
		var ingested int64
		maxTables, samples, sum := 0, 0, 0
		start := time.Now()
		for i := 0; i < writes; i++ {
			row := fmt.Sprintf("user%08d", rng.Intn(keys))
			rng.Read(val)
			if _, err := tab.Mutate(row, []Mutation{Set("f", "q", val)}); err != nil {
				t.Fatal(err)
			}
			ingested += int64(len(row) + valueLen)
			if i%1000 == 0 {
				n := len(tab.SSTables())
				maxTables, sum, samples = max(maxTables, n), sum+n, samples+1
			}
		}
		elapsed := time.Since(start)
		// Let the compactor finish what is queued, then measure reads.
		time.Sleep(time.Second)
		for tab.MemtableSize() >= mem {
			time.Sleep(50 * time.Millisecond)
		}
		tables := len(tab.SSTables())
		before := tab.BlockReads()
		for i := 0; i < reads; i++ {
			if _, err := tab.Read(fmt.Sprintf("user%08d", rng.Intn(keys)), ReadOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		blocks := float64(tab.BlockReads()-before) / reads
		var disk int64
		for _, n := range tab.SSTables() {
			if sz, err := fs.Size(n); err == nil {
				disk += sz
			}
		}
		live := int64(keys) * int64(len("user00000000")+valueLen)
		wa := float64(tab.Stats.CompactionBytes.Load()) / float64(ingested)
		fmt.Printf("%-34s %8d %8d %10.2f %10.2f %10.2f %9.3f\n", pc.name, tables, maxTables, wa, blocks, float64(disk)/float64(live), float64(elapsed.Milliseconds())/writes)
		tab.Close()
		log.Close()
	}
}

// TestCompareBlockCache reads a skewed key distribution from a flushed table
// with caches of several sizes. Run with COMPARE_COMPACTION=1 as above.
func TestCompareBlockCache(t *testing.T) {
	if os.Getenv("COMPARE_COMPACTION") == "" {
		t.Skip("set COMPARE_COMPACTION=1")
	}
	const keys, reads = 100000, 200000
	fmt.Printf("%-12s %12s %12s %10s\n", "cache", "file reads/get", "hit rate", "µs/get")
	for _, size := range []int64{0, 1 << 20, 8 << 20, 64 << 20} {
		fs, err := gfs.NewLocal(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		log, err := commitlog.Open(fs, "log", commitlog.Options{})
		if err != nil {
			t.Fatal(err)
		}
		var cache *sstable.BlockCache
		if size > 0 {
			cache = sstable.NewBlockCache(size)
		}
		tab, err := Open(Options{
			Table: "t", FS: fs, Dir: "tablets/t", Log: log, BlockCache: cache,
			SSTable:  sstable.WriterOptions{BlockSize: 4096},
			Families: map[string]FamilyPolicy{"f": {MaxVersions: 1}},
		})
		if err != nil {
			t.Fatal(err)
		}
		val := make([]byte, 100)
		for i := 0; i < keys; i++ {
			if _, err := tab.Mutate(fmt.Sprintf("user%08d", i), []Mutation{Set("f", "q", val)}); err != nil {
				t.Fatal(err)
			}
			if i%20000 == 19999 {
				if err := tab.MinorCompaction(); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := tab.MajorCompaction(); err != nil {
			t.Fatal(err)
		}
		rng := rand.New(rand.NewSource(2))
		zipf := rand.NewZipf(rng, 1.2, 1, keys-1)
		before := tab.BlockReads()
		start := time.Now()
		for i := 0; i < reads; i++ {
			if _, err := tab.Read(fmt.Sprintf("user%08d", zipf.Uint64()), ReadOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		el := time.Since(start)
		hit := "-"
		if cache != nil {
			h, m := cache.Hits.Load(), cache.Misses.Load()
			hit = fmt.Sprintf("%.1f%%", 100*float64(h)/float64(h+m))
		}
		label := "none"
		if size > 0 {
			label = fmt.Sprintf("%d MB", size>>20)
		}
		fmt.Printf("%-12s %12.3f %12s %10.1f\n", label, float64(tab.BlockReads()-before)/reads, hit, float64(el.Microseconds())/reads)
		tab.Close()
		log.Close()
	}
}
