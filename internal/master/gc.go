package master

import (
	"context"
	"strings"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/metadata"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
)

// SSTable garbage collection (Section 6, exploiting immutability).
//
// Because SSTables are immutable, removing deleted data means collecting
// obsolete SSTables, and the master does that with a mark-and-sweep over the set
// of SSTables, where METADATA contains the set of roots. A compaction leaves its
// inputs on disk, a split leaves the parent's files shared by both children, and
// a deleted table leaves everything behind; none of these are removed by the
// tablet servers.
//
// A file can be unreferenced and still needed: a compaction writes its output
// and only then records it in the tablet's manifest. If the sweep ran between
// the two, it would delete a file that is about to become live. So the sweep
// deletes only files that are both unreferenced and older than the start of the
// mark phase by a grace period. A file written during or after the mark is never
// touched.

func (m *Master) gcLoop(ctx context.Context) {
	t := newTicker(m.cfg.GCInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		m.CollectGarbage(ctx)
		m.TrimLogs(ctx)
	}
}

// CollectGarbage runs one mark-and-sweep and returns how many files it deleted.
func (m *Master) CollectGarbage(ctx context.Context) (int, error) {
	if err := m.guard(); err != nil {
		return 0, err
	}
	m.Stats.GCRuns.Add(1)
	markStart := time.Now()

	// Mark: every SSTable that some tablet's manifest lists. The root tablet's
	// manifest is a file; every other tablet's is a METADATA row.
	live := map[string]bool{}
	if man, ok, err := tablet.NewFileStore(m.cfg.FS, "root/MANIFEST").Load(); err != nil {
		return 0, err
	} else if ok {
		for _, s := range man.SSTables {
			live[s] = true
		}
	}
	for _, rng := range [][2]string{{"", metadata.RootTabletEnd}, {metadata.RootTabletEnd, ""}} {
		descs, err := m.scanDescriptors(ctx, rng[0], rng[1])
		if err != nil {
			return 0, err
		}
		for _, d := range descs {
			for _, s := range d.SSTables {
				live[s] = true
			}
		}
	}

	// Sweep.
	cutoff := markStart.Add(-m.cfg.GCGrace)
	deleted := 0
	tables, err := m.cfg.FS.Dirs("tablets")
	if err != nil {
		return 0, err
	}
	for _, table := range tables {
		ends, err := m.cfg.FS.Dirs("tablets/" + table)
		if err != nil {
			return deleted, err
		}
		for _, end := range ends {
			dir := "tablets/" + table + "/" + end
			files, err := m.cfg.FS.List(dir)
			if err != nil {
				return deleted, err
			}
			for _, f := range files {
				name := dir + "/" + f
				isSST := strings.HasSuffix(f, ".sst")
				isTmp := strings.HasSuffix(f, ".sst.tmp") // a writer that died partway
				if (!isSST && !isTmp) || (isSST && live[name]) {
					continue
				}
				mt, err := m.cfg.FS.ModTime(name)
				if err != nil || mt.After(cutoff) {
					continue
				}
				if err := m.cfg.FS.Remove(name); err == nil {
					deleted++
				}
			}
		}
	}
	m.Stats.GCDeleted.Add(int64(deleted))
	return deleted, nil
}

func newTicker(d time.Duration) *time.Ticker { return time.NewTicker(d) }
