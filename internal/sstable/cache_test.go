package sstable

import (
	"bytes"
	"sync"
	"testing"
)

func scanEntries(t *testing.T, r *Reader) []testEntry {
	t.Helper()
	var out []testEntry
	it := r.NewIterator()
	for it.Seek(nil); it.Valid(); it.Next() {
		out = append(out, testEntry{append([]byte(nil), it.Key()...), append([]byte(nil), it.Value()...)})
	}
	if it.Err() != nil {
		t.Fatal(it.Err())
	}
	return out
}

func TestCacheServesRepeatedReadsWithoutTouchingTheFile(t *testing.T) {
	entries := genEntries(2000, 100)
	fs, name := build(t, entries, WriterOptions{BlockSize: 1024})
	r := open(t, fs, name)
	r.UseCache(NewBlockCache(64 << 20))

	first := scanEntries(t, r)
	reads := r.Stats.BlockReads.Load()
	if reads == 0 || int(reads) != r.NumBlocks() {
		t.Fatalf("first scan read %d blocks of %d", reads, r.NumBlocks())
	}
	second := scanEntries(t, r)
	if got := r.Stats.BlockReads.Load(); got != reads {
		t.Errorf("second scan went to the file %d more times", got-reads)
	}
	if len(first) != len(entries) || len(second) != len(entries) {
		t.Fatalf("scans returned %d and %d entries, want %d", len(first), len(second), len(entries))
	}
	for i := range entries {
		if !bytes.Equal(first[i].key, entries[i].key) || !bytes.Equal(second[i].val, entries[i].val) {
			t.Fatalf("entry %d differs", i)
		}
	}
}

func TestCacheStaysWithinItsCapacity(t *testing.T) {
	fs, name := build(t, genEntries(4000, 100), WriterOptions{BlockSize: 1024})
	r := open(t, fs, name)
	c := NewBlockCache(32 << 10)
	r.UseCache(c)
	for i := 0; i < 3; i++ {
		scanEntries(t, r)
	}
	if c.Bytes() > 32<<10 {
		t.Errorf("cache holds %d bytes, capacity %d", c.Bytes(), 32<<10)
	}
	if c.Bytes() == 0 {
		t.Error("cache holds nothing")
	}
}

func TestTwoReadersDoNotShareBlocks(t *testing.T) {
	a, b := genEntries(300, 50), genEntries(300, 80)
	fsa, na := build(t, a, WriterOptions{BlockSize: 512})
	fsb, nb := build(t, b, WriterOptions{BlockSize: 512})
	ra, rb := open(t, fsa, na), open(t, fsb, nb)
	c := NewBlockCache(8 << 20)
	ra.UseCache(c)
	rb.UseCache(c)
	scanEntries(t, ra)
	got := scanEntries(t, rb)
	for i := range b {
		if !bytes.Equal(got[i].val, b[i].val) {
			t.Fatalf("reader b returned reader a's block at entry %d", i)
		}
	}
}

func TestCacheUnderConcurrentScans(t *testing.T) {
	entries := genEntries(3000, 100)
	fs, name := build(t, entries, WriterOptions{BlockSize: 1024})
	r := open(t, fs, name)
	r.UseCache(NewBlockCache(16 << 10)) // small, so blocks are evicted while others read them
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 3; i++ {
				got := scanEntries(t, r)
				if len(got) != len(entries) {
					t.Errorf("scan returned %d entries", len(got))
					return
				}
				for j := range got {
					if !bytes.Equal(got[j].val, entries[j].val) {
						t.Errorf("entry %d wrong", j)
						return
					}
				}
			}
		}()
	}
	wg.Wait()
}
