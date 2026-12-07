package tablet

import (
	"bytes"
	"fmt"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	"github.com/tusharshrivastava62/bigtable-go/internal/commitlog"
	"github.com/tusharshrivastava62/bigtable-go/internal/memtable"
	"github.com/tusharshrivastava62/bigtable-go/internal/sstable"
)

// Compactions (Section 5.4). All three kinds are one operation over a run of
// SSTables, with the memtable optionally included:
//
//	minor    memtable only: freeze it and write it out as a new SSTable
//	merging  the memtable and a run of SSTables become one SSTable
//	major    the memtable and every SSTable become one SSTable, and deletion
//	         entries are dropped
//
// A minor compaction shrinks memory use and shortens log replay after a crash.
// A merging compaction bounds how many SSTables a read must consult. A major
// compaction produces an SSTable with no deletion information, which reclaims
// the space of deleted data and ensures it disappears from the system in a
// timely fashion.
//
// Reads and writes continue throughout. The new SSTable is built aside, the
// manifest is saved, and only then is the in-memory version swapped.

// ActionKind names a compaction.
type ActionKind int

const (
	ActionNone ActionKind = iota
	ActionMinor
	ActionMerge
	ActionMajor
)

// Action is a policy's decision. For ActionMerge, [Lo, Hi) is the run of
// SSTables to merge, counted newest first.
type Action struct {
	Kind   ActionKind
	Lo, Hi int
}

// SSTInfo describes an SSTable to a Policy.
type SSTInfo struct {
	Name    string
	Entries uint64
	Blocks  int
	Bytes   int64
}

// PolicyState is what a Policy sees when it decides.
type PolicyState struct {
	MemtableBytes int64
	SSTables      []SSTInfo // newest first
	SinceMajor    time.Duration
}

// Policy chooses compactions. The paper's strategy is the default; others can
// be plugged in to compare write and read amplification.
type Policy interface {
	Pick(PolicyState) Action
}

// PaperPolicy is the strategy of Section 5.4: a minor compaction when the
// memtable fills, a merging compaction when too many SSTables accumulate, and a
// major compaction periodically.
type PaperPolicy struct {
	MemtableBytes int64         // default DefaultMemtableBytes
	MaxSSTables   int           // default 8
	MergeWidth    int           // newest SSTables merged at once; default 4
	MajorInterval time.Duration // zero disables periodic major compactions
}

func (p PaperPolicy) Pick(s PolicyState) Action {
	memBytes := p.MemtableBytes
	if memBytes <= 0 {
		memBytes = DefaultMemtableBytes
	}
	maxSST, width := p.MaxSSTables, p.MergeWidth
	if maxSST <= 0 {
		maxSST = 8
	}
	if width < 2 {
		width = 4
	}
	switch {
	case p.MajorInterval > 0 && s.SinceMajor >= p.MajorInterval && len(s.SSTables) > 1:
		return Action{Kind: ActionMajor}
	case len(s.SSTables) > maxSST:
		hi := width
		if hi > len(s.SSTables) {
			hi = len(s.SSTables)
		}
		return Action{Kind: ActionMerge, Lo: 0, Hi: hi}
	case s.MemtableBytes >= memBytes:
		return Action{Kind: ActionMinor}
	}
	return Action{}
}

// SizeTieredPolicy merges runs of SSTables of similar size. Each new SSTable
// starts small; once MinMerge neighbours are within Ratio of each other in size
// they become one SSTable of about their combined size, so a byte is rewritten
// about once per tier instead of once per merge of the newest few. Reads consult
// more SSTables than under PaperPolicy right after a merge, fewer on average
// once the tiers fill.
type SizeTieredPolicy struct {
	MemtableBytes int64   // default DefaultMemtableBytes
	MinMerge      int     // SSTables of one tier needed before merging; default 4
	MaxMerge      int     // most SSTables merged at once; default 8
	Ratio         float64 // size spread within a tier; default 2
}

func (p SizeTieredPolicy) Pick(s PolicyState) Action {
	memBytes := p.MemtableBytes
	if memBytes <= 0 {
		memBytes = DefaultMemtableBytes
	}
	minMerge, maxMerge, ratio := p.MinMerge, p.MaxMerge, p.Ratio
	if minMerge < 2 {
		minMerge = 4
	}
	if maxMerge < minMerge {
		maxMerge = 2 * minMerge
	}
	if ratio < 1 {
		ratio = 2
	}
	if s.MemtableBytes >= memBytes {
		return Action{Kind: ActionMinor}
	}
	n := len(s.SSTables)
	for i := 0; i+minMerge <= n; i++ {
		lo, hi := s.SSTables[i].Bytes, s.SSTables[i].Bytes
		j := i + 1
		for ; j < n && j-i < maxMerge; j++ {
			b := s.SSTables[j].Bytes
			nlo, nhi := min(lo, b), max(hi, b)
			if float64(nhi) > ratio*float64(nlo) {
				break
			}
			lo, hi = nlo, nhi
		}
		if j-i >= minMerge {
			return Action{Kind: ActionMerge, Lo: i, Hi: j}
		}
	}
	return Action{}
}

// FlushOnlyPolicy writes the memtable out when it fills and never merges. It is
// the lower bound on write amplification and the upper bound on read cost, for
// comparison.
type FlushOnlyPolicy struct{ MemtableBytes int64 }

func (p FlushOnlyPolicy) Pick(s PolicyState) Action {
	memBytes := p.MemtableBytes
	if memBytes <= 0 {
		memBytes = DefaultMemtableBytes
	}
	if s.MemtableBytes >= memBytes {
		return Action{Kind: ActionMinor}
	}
	return Action{}
}

// MinorCompaction writes the memtable out as a new SSTable.
func (t *Tablet) MinorCompaction() error {
	err := t.compact(0, 0, true, false)
	if err == nil {
		t.Stats.MinorCompacts.Add(1)
	}
	return err
}

// MergingCompaction merges the SSTables [lo, hi), counted newest first, into
// one SSTable. When the run starts at the newest SSTable the memtable is
// included; a run that starts later leaves the memtable alone, since its data
// is newer than the SSTables in between.
func (t *Tablet) MergingCompaction(lo, hi int) error {
	err := t.compact(lo, hi, lo == 0, false)
	if err == nil {
		t.Stats.MergeCompacts.Add(1)
	}
	return err
}

// MajorCompaction rewrites the memtable and every SSTable as a single SSTable
// without deletion entries or garbage-collected versions.
//
// A deletion entry hides data by timestamp, not by age of the file, so once
// the entry is dropped, a write with an explicit timestamp at or below the
// deletion's becomes visible again. Tablet-assigned timestamps always increase,
// so only clients that supply old timestamps can observe this.
func (t *Tablet) MajorCompaction() error {
	t.mu.RLock()
	n := len(t.ver.ssts)
	t.mu.RUnlock()
	err := t.compact(0, n, true, true)
	if err == nil {
		t.Stats.MajorCompacts.Add(1)
	}
	return err
}

func (t *Tablet) compact(lo, hi int, includeMem, dropDeletes bool) error {
	t.compactMu.Lock()
	defer t.compactMu.Unlock()
	if t.closed.Load() {
		return ErrClosed
	}
	if includeMem && lo != 0 {
		// The memtable is newer than every SSTable. Merging it into a run that
		// does not start at the newest SSTable would order its data below
		// SSTables that are older than it.
		return fmt.Errorf("tablet: a compaction that includes the memtable must start at the newest SSTable, got %d", lo)
	}

	// Freeze the memtable. The barrier waits out writes that are between their
	// log append and memtable apply, so every logged record with a sequence
	// number up to redo is in the frozen memtable, and every later one lands in
	// the new memtable.
	if includeMem {
		t.barrier.Lock()
		t.mu.Lock()
		cur := t.ver
		if cur.imm == nil && !cur.mem.Empty() {
			cur.mem.Freeze()
			t.immRedo = t.lastSeq.Load()
			t.ver = &version{mem: memtable.New(), imm: cur.mem, ssts: cur.ssts}
		}
		t.mu.Unlock()
		t.barrier.Unlock()
	}

	t.mu.RLock()
	base := t.ver
	t.mu.RUnlock()
	imm := base.imm
	if lo < 0 || hi > len(base.ssts) || lo > hi {
		return fmt.Errorf("tablet: bad SSTable run [%d,%d) of %d", lo, hi, len(base.ssts))
	}
	inputs := base.ssts[lo:hi]
	if imm == nil && len(inputs) == 0 {
		return nil
	}

	var children []cell.Iterator
	if imm != nil {
		children = append(children, imm.NewIterator())
	}
	for _, f := range inputs {
		children = append(children, f.r.NewIterator())
	}
	name := fmt.Sprintf("%s/%08d.sst", t.opts.Dir, t.man.NextFile)
	entries, err := t.writeCompacted(name, newMergeIter(children), dropDeletes)
	if err != nil {
		return err
	}

	// Install. The manifest changes first so a crash between the two leaves a
	// consistent tablet: either the old SSTables plus the log, or the new one.
	next := t.man
	next.SSTables = nil
	for _, f := range base.ssts[:lo] {
		next.SSTables = append(next.SSTables, f.name)
	}
	if entries > 0 {
		next.SSTables = append(next.SSTables, name)
		next.NextFile++
	}
	for _, f := range base.ssts[hi:] {
		next.SSTables = append(next.SSTables, f.name)
	}
	next.Redo = copyRedo(t.man.Redo)
	if imm != nil {
		// The memtable is now in an SSTable, so every log it drew on has been
		// flushed up to the point it was read.
		next.Redo[t.opts.Log.Dir()] = t.immRedo
		for dir, seq := range t.recovered {
			next.Redo[dir] = seq
		}
		// A log that has been deleted holds nothing; forget it so the list does
		// not grow for ever.
		for dir := range next.Redo {
			if dir == t.opts.Log.Dir() {
				continue
			}
			if segs, err := commitlog.ListSegments(t.opts.FS, dir); err == nil && len(segs) == 0 {
				delete(next.Redo, dir)
			}
		}
	}
	if err := t.store.Save(next); err != nil {
		if entries > 0 {
			t.opts.FS.Remove(name)
		}
		return err
	}
	t.man = next
	if imm != nil {
		t.recovered = map[string]uint64{}
	}

	var added *sstFile
	if entries > 0 {
		if added, err = t.openSSTable(name); err != nil {
			return fmt.Errorf("tablet: open compacted SSTable: %w", err)
		}
	}
	var ssts []*sstFile
	ssts = append(ssts, base.ssts[:lo]...)
	if added != nil {
		ssts = append(ssts, added)
	}
	ssts = append(ssts, base.ssts[hi:]...)

	t.mu.Lock()
	t.ver = &version{mem: t.ver.mem, ssts: ssts}
	t.mu.Unlock()
	if added != nil {
		t.Stats.CompactionBytes.Add(added.r.Size())
	}
	// Drop the version's reference to the replaced SSTables. Readers that
	// already hold one keep the file open until they finish. The files stay on
	// disk for the master's garbage collection to remove (Section 6).
	for _, f := range inputs {
		f.unref()
	}
	return nil
}

// writeCompacted streams a merged iterator into a new SSTable, dropping what
// compaction may drop. It returns the number of entries written; with none, no
// file is created.
func (t *Tablet) writeCompacted(name string, it cell.Iterator, dropDeletes bool) (int, error) {
	vis := visibility{policies: t.policyFor, now: t.opts.Now().UnixMicro()}
	var w *sstable.Writer
	n := 0
	fail := func(err error) (int, error) {
		if w != nil {
			w.Abort()
		}
		return 0, err
	}
	// An SSTable inherited from the tablet this one was split from holds rows
	// outside this tablet's range; they belong to the sibling and must not be
	// copied.
	var lo, hi []byte
	if t.opts.StartRow != "" {
		lo = cell.RowPrefix(t.opts.StartRow)
	}
	if t.opts.EndRow != "" {
		hi = cell.RowPrefix(t.opts.EndRow)
	}
	for it.Seek(lo); it.Valid(); it.Next() {
		if hi != nil && bytes.Compare(it.Key(), hi) >= 0 {
			break
		}
		k, err := cell.DecodeKey(it.Key())
		if err != nil {
			return fail(err)
		}
		live := vis.observe(k)
		keep := live || (k.Kind != cell.KindPut && !dropDeletes)
		if !keep {
			continue
		}
		if w == nil {
			if w, err = sstable.NewWriter(t.opts.FS, name, t.opts.SSTable); err != nil {
				return 0, err
			}
		}
		if err := w.Add(it.Key(), it.Value()); err != nil {
			return fail(err)
		}
		n++
	}
	if err := it.Err(); err != nil {
		return fail(err)
	}
	if w != nil {
		if err := w.Finish(); err != nil {
			return 0, err
		}
	}
	return n, nil
}

// compactLoop runs the tablet's policy in the background.
func (t *Tablet) compactLoop() {
	defer t.wg.Done()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	lastMajor := time.Now()
	for {
		select {
		case <-t.stop:
			return
		case <-t.kick:
		case <-ticker.C:
		}
		for t.runPolicyOnce(&lastMajor) {
		}
	}
}

func (t *Tablet) runPolicyOnce(lastMajor *time.Time) bool {
	t.mu.RLock()
	st := PolicyState{MemtableBytes: t.ver.mem.ApproximateSize(), SinceMajor: time.Since(*lastMajor)}
	for _, f := range t.ver.ssts {
		st.SSTables = append(st.SSTables, SSTInfo{Name: f.name, Entries: f.r.NumEntries(), Blocks: f.r.NumBlocks(), Bytes: f.r.Size()})
	}
	t.mu.RUnlock()
	var err error
	switch a := t.opts.Policy.Pick(st); a.Kind {
	case ActionMinor:
		err = t.MinorCompaction()
	case ActionMerge:
		err = t.MergingCompaction(a.Lo, a.Hi)
	case ActionMajor:
		err = t.MajorCompaction()
		*lastMajor = time.Now()
	default:
		return false
	}
	return err == nil
}
