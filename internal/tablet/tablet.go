// Package tablet implements a Bigtable tablet (Section 5): a contiguous range
// of rows of one table, the unit of distribution and load balancing. A
// tablet's state is a memtable holding recent writes, a sequence of SSTables
// holding older ones, and a redo point into the tablet server's commit log
// (Section 5.3).
//
// Writes go to the commit log and then the memtable. Reads run on a merged view
// of the memtable and the SSTables. Compactions (Section 5.4) move data from
// the memtable into SSTables and keep the number of SSTables bounded.
package tablet

import (
	"bytes"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	"github.com/tusharshrivastava62/bigtable-go/internal/commitlog"
	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
	"github.com/tusharshrivastava62/bigtable-go/internal/memtable"
	"github.com/tusharshrivastava62/bigtable-go/internal/sstable"
)

const (
	// DefaultMemtableBytes is the memtable size that triggers a minor
	// compaction.
	DefaultMemtableBytes = 4 << 20
	rowLockStripes       = 256

	// InternalFamily holds the markers that make retried mutations safe. It is
	// the tablet's own: clients cannot write it and never see it.
	InternalFamily = "_req"
	// DefaultDedupWindow is how long a mutation's marker is kept, and so how long
	// a retry of it is recognized.
	DefaultDedupWindow = 10 * time.Minute
)

var (
	// ErrWrongTablet is returned for a row outside the tablet's range. The
	// client library treats it as a stale location-cache entry (Section 5.1).
	ErrWrongTablet = errors.New("tablet: row is not served by this tablet")
	// ErrUnknownFamily is returned when a mutation names a column family that
	// was not declared (Section 2: a family must exist before data is stored
	// under any column key in it).
	ErrUnknownFamily = errors.New("tablet: unknown column family")
	// ErrEmptyMutation is returned for a mutation with no operations.
	ErrEmptyMutation = errors.New("tablet: mutation has no operations")
	// ErrClosed is returned after Close.
	ErrClosed = errors.New("tablet: closed")
)

// FamilyPolicy is a column family's garbage-collection setting (Section 2):
// keep only the last n versions of a cell, and/or only versions newer than a
// maximum age. Zero values disable the setting. Collection happens during
// compaction, and reads hide what would be collected.
//
// TODO(Section 6, Locality groups): the paper groups several column families into
// a locality group and gives each group its own SSTable per tablet, with its own
// compression and an option to keep it in memory. Here every family of a tablet
// shares its SSTables, so a read of one family reads blocks that also hold the
// others. A group would be a field of the family's declaration and the compaction
// code would write one SSTable per group.
type FamilyPolicy struct {
	MaxVersions int
	MaxAge      time.Duration
}

// Options configures a tablet.
type Options struct {
	Table string
	// StartRow is inclusive and EndRow exclusive; an empty EndRow means the
	// tablet extends to the end of the table.
	StartRow, EndRow string

	FS gfs.FS
	// Dir holds the tablet's SSTables and, by default, its manifest.
	Dir string
	// Store keeps the manifest. If nil, a file in Dir is used.
	Store ManifestStore

	// Log is the tablet server's commit log, shared by all of its tablets.
	Log *commitlog.Log

	// Families declares the column families and their policies. If nil, any
	// family is accepted and none is garbage collected.
	Families map[string]FamilyPolicy

	MemtableBytes int64
	SSTable       sstable.WriterOptions
	// Policy chooses compactions when AutoCompact is set.
	Policy      Policy
	AutoCompact bool
	// BlockCache, if set, holds recently read SSTable blocks. Share one among
	// tablets to bound a server's cache memory.
	BlockCache *sstable.BlockCache
	// Now supplies the clock for timestamps and age-based collection.
	Now func() time.Time
	// DedupWindow is how long the record of an applied mutation is kept. A client
	// must finish retrying within it. Default 10 minutes.
	DedupWindow time.Duration
}

// Stats counts tablet activity.
type Stats struct {
	Mutations       atomic.Int64
	Reads           atomic.Int64
	MinorCompacts   atomic.Int64
	MergeCompacts   atomic.Int64
	MajorCompacts   atomic.Int64
	ReplayedRecords atomic.Int64
	// CompactionBytes is the size of every SSTable written by a compaction of any
	// kind, which divided by the bytes written to the tablet is its write
	// amplification.
	CompactionBytes atomic.Int64
	// Duplicates counts retried mutations recognized and not applied again.
	Duplicates atomic.Int64
	// SSTable activity of files since replaced by compactions.
	retiredBlockReads    atomic.Int64
	retiredBloomNegative atomic.Int64
}

// sstFile is an open SSTable shared by the versions that include it and by
// the reads in flight. It is closed when the last reference is dropped.
type sstFile struct {
	name string
	r    *sstable.Reader
	refs atomic.Int32
	t    *Tablet
}

func (f *sstFile) unref() {
	if f.refs.Add(-1) == 0 {
		f.t.Stats.retiredBlockReads.Add(f.r.Stats.BlockReads.Load())
		f.t.Stats.retiredBloomNegative.Add(f.r.Stats.BloomNegatives.Load())
		f.r.Close()
	}
}

// version is an immutable description of what a read consults. mem takes
// writes; imm is a frozen memtable being written out by a compaction.
type version struct {
	mem  *memtable.Memtable
	imm  *memtable.Memtable
	ssts []*sstFile // newest first
}

// Tablet serves reads and writes for one row range.
type Tablet struct {
	opts  Options
	store ManifestStore
	Stats Stats

	// barrier orders writes against memtable freezes. A write holds it shared
	// from the commit-log append to the memtable apply; a freeze holds it
	// exclusively. Without it a write could be logged with a sequence number
	// below a compaction's redo point yet land in the new memtable, and a
	// crash would lose it.
	barrier  sync.RWMutex
	rowLocks [rowLockStripes]sync.Mutex

	mu  sync.RWMutex // guards ver
	ver *version

	compactMu sync.Mutex // serializes compactions; guards man, immRedo and recovered
	man       Manifest
	immRedo   uint64
	openStats OpenStats
	// recovered holds, for each other server's log replayed at Open, the highest
	// sequence number applied. They become redo points when the memtable that
	// holds the recovered data is flushed.
	recovered map[string]uint64

	lastSeq atomic.Uint64
	lastTs  atomic.Int64
	closed  atomic.Bool

	kick chan struct{}
	stop chan struct{}
	wg   sync.WaitGroup

	// afterAppend, if set, runs between a write's commit-log append and its
	// memtable apply. Tests use it to hold a write in that window.
	afterAppend func(row string)
}

// OpenStats describes how a tablet came up.
type OpenStats struct {
	Duration       time.Duration // the whole Open
	ReplayDuration time.Duration // time spent replaying commit logs
	Replayed       int64         // records applied
	OtherLogs      bool          // some came from another server's log
	SortedLogs     bool          // and that log was read through its sorted segments
}

// OpenStats returns how the tablet was opened.
func (t *Tablet) OpenStats() OpenStats { return t.openStats }

// Open opens a tablet, loading its manifest and replaying the commit log from
// its redo point into a fresh memtable (Section 5.3).
func Open(opts Options) (*Tablet, error) {
	openStart := time.Now()
	if opts.Table == "" || opts.FS == nil || opts.Dir == "" || opts.Log == nil {
		return nil, errors.New("tablet: Table, FS, Dir and Log are required")
	}
	if opts.MemtableBytes <= 0 {
		opts.MemtableBytes = DefaultMemtableBytes
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.DedupWindow <= 0 {
		opts.DedupWindow = DefaultDedupWindow
	}
	if opts.Policy == nil {
		opts.Policy = PaperPolicy{MemtableBytes: opts.MemtableBytes}
	}
	store := opts.Store
	if store == nil {
		store = NewFileStore(opts.FS, opts.Dir+"/MANIFEST")
	}
	man, ok, err := store.Load()
	if err != nil {
		return nil, err
	}
	if !ok {
		man = Manifest{
			Table: opts.Table, StartRow: []byte(opts.StartRow), EndRow: []byte(opts.EndRow),
			NextFile: 1,
		}
	} else if man.Table != opts.Table || string(man.StartRow) != opts.StartRow || string(man.EndRow) != opts.EndRow {
		return nil, fmt.Errorf("tablet: manifest is for a different tablet (%q [%q,%q))", man.Table, man.StartRow, man.EndRow)
	}

	own := opts.Log.Dir()
	man.Redo = copyRedo(man.Redo)
	// Record this server's log in the manifest before serving, so that if this
	// server dies the next owner knows to look in it. A tablet that has run here
	// before keeps its redo point. One that has not has no data in this log: what
	// the log holds for the tablet's table predates the tablet being here (a table
	// of the same name that was deleted, say), so the redo point starts at the end
	// of the log. This is settled before anything is replayed.
	recordOwn := false
	if _, ok := man.Redo[own]; !ok {
		man.Redo[own] = opts.Log.LastSeq()
		recordOwn = true
	}
	t := &Tablet{opts: opts, store: store, man: man, kick: make(chan struct{}, 1), stop: make(chan struct{}),
		recovered: map[string]uint64{}}
	var ssts []*sstFile
	for _, name := range man.SSTables {
		f, err := t.openSSTable(name)
		if err != nil {
			for _, o := range ssts {
				o.unref()
			}
			return nil, fmt.Errorf("tablet: open %s: %w", name, err)
		}
		ssts = append(ssts, f)
	}
	mem := memtable.New()
	t.ver = &version{mem: mem, ssts: ssts}
	t.lastSeq.Store(man.Redo[own])

	// Replay every log the manifest lists, other servers' logs first and this
	// server's last. A tablet that has just moved here, or whose server died,
	// has unflushed data in the previous owner's log.
	var dirs []string
	for d := range man.Redo {
		if d != own {
			dirs = append(dirs, d)
		}
	}
	sort.Strings(dirs)
	dirs = append(dirs, own)
	replayStart := time.Now()
	for _, dir := range dirs {
		dir, after := dir, man.Redo[dir]
		apply := func(r commitlog.Record) error {
			if err := mem.Apply(r.Row, r.Cells); err != nil {
				return err
			}
			if dir == own {
				t.noteSeq(r.Seq)
			} else if r.Seq > t.recovered[dir] {
				t.recovered[dir] = r.Seq
			}
			for _, c := range r.Cells {
				t.noteTs(c.Key.Timestamp)
			}
			t.Stats.ReplayedRecords.Add(1)
			t.openStats.Replayed++
			if dir != own {
				t.openStats.OtherLogs = true
			}
			return nil
		}
		if dir == own {
			err = commitlog.Replay(opts.FS, dir, func(r commitlog.Record) error {
				if r.Table != opts.Table || r.Seq <= after || !t.inRange(r.Row) {
					return nil
				}
				return apply(r)
			})
		} else {
			// Another server's log: if it has been sorted, read only the part
			// that holds this tablet's rows (Section 6).
			var sorted bool
			sorted, err = commitlog.ReplayRange(opts.FS, dir, opts.Table, opts.StartRow, opts.EndRow, after, apply)
			if sorted {
				t.openStats.SortedLogs = true
			}
		}
		if err != nil {
			t.Close()
			return nil, fmt.Errorf("tablet: replay %s: %w", dir, err)
		}
	}
	t.openStats.ReplayDuration = time.Since(replayStart)

	if recordOwn {
		t.compactMu.Lock()
		err := store.Save(t.man)
		t.compactMu.Unlock()
		if err != nil {
			t.Close()
			return nil, fmt.Errorf("tablet: recording the commit log in the manifest: %w", err)
		}
	}
	if opts.AutoCompact {
		t.wg.Add(1)
		go t.compactLoop()
	}
	t.openStats.Duration = time.Since(openStart)
	return t, nil
}

func (t *Tablet) openSSTable(name string) (*sstFile, error) {
	rf, err := t.opts.FS.Open(name)
	if err != nil {
		return nil, err
	}
	r, err := sstable.Open(rf)
	if err != nil {
		rf.Close()
		return nil, err
	}
	r.UseCache(t.opts.BlockCache)
	f := &sstFile{name: name, r: r, t: t}
	f.refs.Store(1)
	return f, nil
}

// Close stops background work and closes the SSTables. It does not flush the
// memtable; the commit log already holds those writes.
func (t *Tablet) Close() error {
	if !t.closed.CompareAndSwap(false, true) {
		return nil
	}
	close(t.stop)
	t.wg.Wait()
	t.compactMu.Lock()
	defer t.compactMu.Unlock()
	t.mu.Lock()
	v := t.ver
	t.mu.Unlock()
	for _, f := range v.ssts {
		f.unref()
	}
	return nil
}

func (t *Tablet) inRange(row string) bool {
	return row >= t.opts.StartRow && (t.opts.EndRow == "" || row < t.opts.EndRow)
}

// Range returns the tablet's row range.
func (t *Tablet) Range() (table, start, end string) {
	return t.opts.Table, t.opts.StartRow, t.opts.EndRow
}

// SSTables returns the names of the SSTables that make up the tablet, newest
// first. The master's garbage collection treats exactly these as live
// (Section 6, exploiting immutability).
func (t *Tablet) SSTables() []string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	names := make([]string, len(t.ver.ssts))
	for i, f := range t.ver.ssts {
		names[i] = f.name
	}
	return names
}

// Manifest returns a copy of the tablet's persistent description: its SSTables
// and redo point.
func (t *Tablet) Manifest() Manifest {
	t.compactMu.Lock()
	defer t.compactMu.Unlock()
	m := t.man
	m.SSTables = append([]string(nil), m.SSTables...)
	m.Redo = copyRedo(m.Redo)
	return m
}

func copyRedo(r map[string]uint64) map[string]uint64 {
	out := make(map[string]uint64, len(r)+1)
	for k, v := range r {
		out[k] = v
	}
	return out
}

// OwnedBytes returns the size of the SSTables that live in this tablet's own
// directory. SSTables inherited from a tablet it was split from are not counted,
// so a fresh child is not mistaken for a large tablet and split again before it
// has written anything of its own.
func (t *Tablet) OwnedBytes() int64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	var n int64
	for _, f := range t.ver.ssts {
		if strings.HasPrefix(f.name, t.opts.Dir+"/") {
			n += f.r.Size()
		}
	}
	return n
}

// HasInheritedSSTables reports whether the tablet still reads SSTables written
// by the tablet it was split from. A major compaction rewrites them into its own
// directory, restricted to its own rows.
func (t *Tablet) HasInheritedSSTables() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, f := range t.ver.ssts {
		if !strings.HasPrefix(f.name, t.opts.Dir+"/") {
			return true
		}
	}
	return false
}

// SplitPoint suggests a row at which to split the tablet in two, so that the
// first half is [start, row) and the second [row, end). It samples the SSTables'
// block indexes and picks the median row, so it works from what is already
// flushed; the caller should flush the memtable first. ok is false if the
// tablet has too little data to divide.
func (t *Tablet) SplitPoint() (row string, ok bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	seen := map[string]bool{}
	var rows []string
	for _, f := range t.ver.ssts {
		for _, k := range f.r.BlockLastKeys() {
			key, err := cell.DecodeKey(k)
			if err != nil {
				continue
			}
			r := key.Row
			if r > t.opts.StartRow && (t.opts.EndRow == "" || r < t.opts.EndRow) && !seen[r] {
				seen[r] = true
				rows = append(rows, r)
			}
		}
	}
	if len(rows) < 2 {
		return "", false
	}
	sort.Strings(rows)
	return rows[len(rows)/2], true
}

// MemtableSize returns the approximate size of the active memtable.
func (t *Tablet) MemtableSize() int64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.ver.mem.ApproximateSize()
}

// BlockReads returns the data blocks read from SSTables since the tablet was
// opened.
func (t *Tablet) BlockReads() int64 {
	n := t.Stats.retiredBlockReads.Load()
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, f := range t.ver.ssts {
		n += f.r.Stats.BlockReads.Load()
	}
	return n
}

// BloomNegatives returns how many SSTable lookups a Bloom filter ruled out.
func (t *Tablet) BloomNegatives() int64 {
	n := t.Stats.retiredBloomNegative.Load()
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, f := range t.ver.ssts {
		n += f.r.Stats.BloomNegatives.Load()
	}
	return n
}

func (t *Tablet) noteSeq(seq uint64) {
	for {
		cur := t.lastSeq.Load()
		if seq <= cur || t.lastSeq.CompareAndSwap(cur, seq) {
			return
		}
	}
}

func (t *Tablet) noteTs(ts int64) {
	for {
		cur := t.lastTs.Load()
		if ts <= cur || t.lastTs.CompareAndSwap(cur, ts) {
			return
		}
	}
}

// nextTs returns a timestamp in microseconds that is greater than any the
// tablet has assigned or replayed, so a delete followed by a write in the same
// row always orders correctly even if the wall clock stalls.
func (t *Tablet) nextTs() int64 {
	now := t.opts.Now().UnixMicro()
	for {
		last := t.lastTs.Load()
		n := now
		if n <= last {
			n = last + 1
		}
		if t.lastTs.CompareAndSwap(last, n) {
			return n
		}
	}
}

func (t *Tablet) policyFor(family string) FamilyPolicy {
	if family == InternalFamily {
		return FamilyPolicy{MaxAge: t.opts.DedupWindow}
	}
	return t.opts.Families[family]
}

// ---------------------------------------------------------------------------
// Reads
// ---------------------------------------------------------------------------

// ColumnFilter selects a column, or with AnyQualifier a whole family.
type ColumnFilter struct {
	Family       string
	Qualifier    string
	AnyQualifier bool
}

// ReadOptions limits what a read or scan returns (Section 3).
type ReadOptions struct {
	Columns []ColumnFilter // empty selects every column
	// Start and End bound the version timestamps to [Start, End); End == 0
	// means no upper bound.
	Start, End int64
	// MaxVersions is the number of versions returned per column, newest
	// first. Zero means 1; AllVersions means no limit.
	MaxVersions int

	// internal lets a read see the tablet's own bookkeeping family. Only code in
	// this package can set it.
	internal bool
}

// AllVersions asks for every version of each column.
const AllVersions = -1

func (o ReadOptions) maxVersions() int {
	switch {
	case o.MaxVersions < 0:
		return math.MaxInt
	case o.MaxVersions == 0:
		return 1
	}
	return o.MaxVersions
}

func (o ReadOptions) matchesColumn(family, qualifier string) bool {
	if len(o.Columns) == 0 {
		return true
	}
	for _, c := range o.Columns {
		if c.Family == family && (c.AnyQualifier || c.Qualifier == qualifier) {
			return true
		}
	}
	return false
}

// nextWanted returns the key to seek to after k, a key in a column the read did
// not ask for: the start of the next wanted column or family in k's row, or the
// start of the next row if there is none. Positions are family then qualifier.
// A column in a new family is reached through the start of the family, so the
// family's deletion entries are seen on the way.
func (o ReadOptions) nextWanted(k cell.Key) []byte {
	var bestFam, bestQual string
	found, sameFam := false, false
	for _, c := range o.Columns {
		var fam, qual string
		switch {
		case c.Family < k.Family:
			continue
		case c.Family == k.Family:
			if c.AnyQualifier || c.Qualifier <= k.Qualifier {
				continue
			}
			fam, qual = c.Family, c.Qualifier
		default:
			fam, qual = c.Family, ""
		}
		if !found || fam < bestFam || (fam == bestFam && qual < bestQual) {
			bestFam, bestQual, found = fam, qual, true
			sameFam = fam == k.Family
		}
	}
	switch {
	case !found:
		return cell.RowEnd(k.Row)
	case sameFam:
		return cell.ColumnPrefix(k.Row, bestFam, bestQual)
	default:
		return cell.FamilyPrefix(k.Row, bestFam)
	}
}

func (o ReadOptions) matchesTime(ts int64) bool {
	return ts >= o.Start && (o.End == 0 || ts < o.End)
}

func (t *Tablet) acquire() *version {
	t.mu.RLock()
	v := t.ver
	for _, f := range v.ssts {
		f.refs.Add(1)
	}
	t.mu.RUnlock()
	return v
}

func (t *Tablet) release(v *version) {
	for _, f := range v.ssts {
		f.unref()
	}
}

// Read returns the live cells of one row, ordered by column and then newest
// version first (Section 2).
//
// TODO(Section 6, Caching for read performance): the paper's Scan Cache holds
// the key-value pairs this call returns, for applications that read the same
// data repeatedly, in front of the block cache (sstable.BlockCache) that holds
// SSTable blocks. It would sit here, keyed by row and read options, and be
// dropped for a row when that row is written. There is no Scan Cache.
func (t *Tablet) Read(row string, opts ReadOptions) ([]cell.Cell, error) {
	if t.closed.Load() {
		return nil, ErrClosed
	}
	if !t.inRange(row) {
		return nil, ErrWrongTablet
	}
	t.Stats.Reads.Add(1)
	var out []cell.Cell
	err := t.scanKeys(cell.RowPrefix(row), cell.RowEnd(row), &row, opts, 0, func(c cell.Cell) bool {
		out = append(out, c)
		return true
	})
	return out, err
}

// Scan calls fn for each live cell in rows [startRow, endRow) that the tablet
// serves, in key order, until fn returns false or rowLimit rows (if non-zero)
// have been returned. An empty endRow means the end of the tablet. A scan never
// crosses a tablet boundary; the client library continues in the next tablet.
func (t *Tablet) Scan(startRow, endRow string, opts ReadOptions, rowLimit int64, fn func(cell.Cell) bool) error {
	if t.closed.Load() {
		return ErrClosed
	}
	if startRow < t.opts.StartRow {
		startRow = t.opts.StartRow
	}
	if t.opts.EndRow != "" && (endRow == "" || endRow > t.opts.EndRow) {
		endRow = t.opts.EndRow
	}
	var lo, hi []byte
	if startRow != "" {
		lo = cell.RowPrefix(startRow)
	}
	if endRow != "" {
		hi = cell.RowPrefix(endRow)
	}
	t.Stats.Reads.Add(1)
	return t.scanKeys(lo, hi, nil, opts, rowLimit, fn)
}

// scanKeys walks encoded keys in [lo, hi) over a merged view of every source.
// If pointRow is set, SSTables whose Bloom filter rules out the row (or the
// requested columns of it) are not consulted at all.
func (t *Tablet) scanKeys(lo, hi []byte, pointRow *string, opts ReadOptions, rowLimit int64, fn func(cell.Cell) bool) error {
	v := t.acquire()
	defer t.release(v)

	children := []cell.Iterator{v.mem.NewIterator()}
	if v.imm != nil {
		children = append(children, v.imm.NewIterator())
	}
	for _, f := range v.ssts {
		if pointRow != nil && !mayContain(f.r, *pointRow, opts) {
			continue
		}
		children = append(children, f.r.NewIterator())
	}
	it := newMergeIter(children)

	vis := visibility{policies: t.policyFor, now: t.opts.Now().UnixMicro()}
	maxV := opts.maxVersions()
	var (
		curRow, curFam, curQual string
		haveRow, haveCol        bool
		colCount                int
		rowsStarted             int64
	)
	// A read that cannot use most of what a row holds (the records of applied
	// requests, old versions, columns it did not ask for) moves past them with a
	// seek instead of decoding every key. Without that a row written often holds
	// thousands of keys and every read and write of it pays for all of them.
	var (
		skipTo    []byte
		overLimit int // keys of the current column past the version limit
		unwanted  int // keys passed over since the last one the read used
		// A seek costs more than stepping to the next key, because it positions
		// every source again. Step a few keys first so a row with one marker or
		// one extra version is not made slower.
		nextSeekAt = 8
	)
	for it.Seek(lo); it.Valid(); {
		if skipTo != nil {
			target := skipTo
			skipTo = nil
			it.Seek(target)
			continue
		}
		key := it.Key()
		if hi != nil && bytes.Compare(key, hi) >= 0 {
			break
		}
		if lo != nil && bytes.Compare(key, lo) < 0 {
			return fmt.Errorf("tablet: a scan from %q was handed key %q by source %d of %d (memtable, immutable memtable, then %d SSTables)",
				lo, key, it.source(), len(children), len(v.ssts))
		}
		k, err := cell.DecodeKey(key)
		if err != nil {
			return err
		}
		if k.Family == InternalFamily && !opts.internal {
			if unwanted++; unwanted >= nextSeekAt {
				skipTo, unwanted = cell.FamilyEnd(k.Row, k.Family), 0
			} else {
				it.Next()
			}
			continue
		}
		if !vis.observe(k) {
			it.Next()
			continue
		}
		// A family deletion is stored under the empty qualifier, among that
		// column's versions by timestamp, and it hides every column of the
		// family. Nothing may seek over the empty qualifier before it has been
		// read through, or a deletion further down it is never seen.
		if !opts.matchesColumn(k.Family, k.Qualifier) {
			if unwanted++; unwanted >= nextSeekAt && k.Qualifier != "" {
				skipTo, unwanted = opts.nextWanted(k), 0
			} else {
				it.Next()
			}
			continue
		}
		unwanted = 0
		if !opts.matchesTime(k.Timestamp) {
			it.Next()
			continue
		}
		if !haveRow || k.Row != curRow {
			if rowLimit > 0 && rowsStarted >= rowLimit {
				return nil
			}
			rowsStarted++
			curRow, haveRow, haveCol = k.Row, true, false
		}
		if !haveCol || k.Family != curFam || k.Qualifier != curQual {
			curFam, curQual, haveCol = k.Family, k.Qualifier, true
			colCount, overLimit = 0, 0
		}
		if colCount >= maxV {
			if overLimit++; overLimit >= nextSeekAt && k.Qualifier != "" {
				skipTo = cell.ColumnEnd(k.Row, k.Family, k.Qualifier)
			} else {
				it.Next()
			}
			continue
		}
		colCount++
		if !fn(cell.Cell{Key: k, Value: append([]byte(nil), it.Value()...)}) {
			return nil
		}
		it.Next()
	}
	return it.Err()
}

// mayContain applies an SSTable's Bloom filter to a point read.
func mayContain(r *sstable.Reader, row string, opts ReadOptions) bool {
	if len(opts.Columns) == 0 {
		return r.MayContainRow(row)
	}
	for _, c := range opts.Columns {
		if c.AnyQualifier {
			return r.MayContainRow(row)
		}
	}
	for _, c := range opts.Columns {
		if r.MayContainColumn(row, c.Family, c.Qualifier) {
			return true
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// Writes
// ---------------------------------------------------------------------------

func (t *Tablet) rowLock(row string) *sync.Mutex {
	h := fnv.New32a()
	h.Write([]byte(row))
	return &t.rowLocks[h.Sum32()%rowLockStripes]
}

// Mutate applies a set of operations to one row atomically (Section 3: every
// read or write of data under a single row key is atomic). It returns the
// largest timestamp it assigned or used.
func (t *Tablet) Mutate(row string, muts []Mutation) (int64, error) {
	ts, _, err := t.modify(row, nil, "", func([]cell.Cell) ([]Mutation, error) { return muts, nil })
	return ts, err
}

// MutateWithID is Mutate made safe to retry. requestID names this mutation; if a
// mutation with that ID was already applied to the row, nothing is written and
// the original commit timestamp is returned with duplicate set. Applying a
// mutation and recording its ID is one atomic row write, so the record is as
// durable as the data: it survives a crash, a recovery from the commit log, a
// split and a move to another server.
func (t *Tablet) MutateWithID(row string, muts []Mutation, requestID string) (ts int64, duplicate bool, err error) {
	return t.modify(row, nil, requestID, func([]cell.Cell) ([]Mutation, error) { return muts, nil })
}

// ReadModifyWrite reads a row, lets fn compute mutations from what it read, and
// applies them, all atomically with respect to other writers of the row
// (Section 3: single-row transactions for atomic read-modify-write sequences).
// If fn returns no mutations, nothing is written.
func (t *Tablet) ReadModifyWrite(row string, opts ReadOptions, fn func(current []cell.Cell) ([]Mutation, error)) (int64, error) {
	ts, _, err := t.modify(row, &opts, "", fn)
	return ts, err
}

// MutateIf applies muts only if every check holds, atomically with the read of
// the checked cells: no other write to the row falls between the check and the
// mutation (Section 3, single-row transactions). With a request ID a retry of an
// applied request is recognized and reports applied. It returns the commit
// timestamp, whether the mutations were applied, and whether this was a retry.
func (t *Tablet) MutateIf(row string, checks []Check, muts []Mutation, requestID string) (ts int64, applied, duplicate bool, err error) {
	applied = true
	opts := ReadOptions{MaxVersions: 1}
	for _, c := range checks {
		opts.Columns = append(opts.Columns, ColumnFilter{Family: c.Family, Qualifier: c.Qualifier})
	}
	ts, duplicate, err = t.modify(row, &opts, requestID, func(cur []cell.Cell) ([]Mutation, error) {
		for _, c := range checks {
			var have int64
			for _, x := range cur {
				if x.Key.Family == c.Family && x.Key.Qualifier == c.Qualifier {
					have = x.Key.Timestamp
					break
				}
			}
			if have != c.Timestamp {
				applied = false
				return nil, nil
			}
		}
		return muts, nil
	})
	if err != nil {
		return 0, false, false, err
	}
	return ts, applied, duplicate, nil
}

// markerFor returns the cell that records an applied mutation: one column of the
// internal family named by the request ID, holding the commit timestamp.
func markerFor(row, requestID string, markerTs, commitTs int64) cell.Cell {
	return cell.Cell{
		Key:   cell.Key{Row: row, Family: InternalFamily, Qualifier: requestID, Timestamp: markerTs, Kind: cell.KindPut},
		Value: EncodeCounter(commitTs),
	}
}

func (t *Tablet) modify(row string, readOpts *ReadOptions, requestID string, fn func([]cell.Cell) ([]Mutation, error)) (int64, bool, error) {
	if t.closed.Load() {
		return 0, false, ErrClosed
	}
	if !t.inRange(row) {
		return 0, false, ErrWrongTablet
	}
	t.barrier.RLock()
	defer t.barrier.RUnlock()
	l := t.rowLock(row)
	l.Lock()
	defer l.Unlock()

	// A retry of a mutation that already took effect is recognized under the row
	// lock, so two attempts racing each other cannot both apply it.
	if requestID != "" {
		got, err := t.Read(row, ReadOptions{
			Columns: []ColumnFilter{{Family: InternalFamily, Qualifier: requestID}}, internal: true,
		})
		if err != nil {
			return 0, false, err
		}
		if len(got) > 0 {
			ts, err := DecodeCounter(got[0].Value)
			if err != nil {
				return 0, false, err
			}
			t.Stats.Duplicates.Add(1)
			return ts, true, nil
		}
	}

	var cur []cell.Cell
	if readOpts != nil {
		var err error
		if cur, err = t.Read(row, *readOpts); err != nil {
			return 0, false, err
		}
	}
	muts, err := fn(cur)
	if err != nil {
		return 0, false, err
	}
	if readOpts != nil && len(muts) == 0 {
		return 0, false, nil
	}
	cells, ts, err := t.resolve(row, muts)
	if err != nil {
		return 0, false, err
	}
	if requestID != "" {
		cells = append(cells, markerFor(row, requestID, t.nextTs(), ts))
	}
	seq, err := t.opts.Log.Append(t.opts.Table, row, cells)
	if err != nil {
		return 0, false, err
	}
	if t.afterAppend != nil {
		t.afterAppend(row)
	}
	t.mu.RLock()
	mem := t.ver.mem
	t.mu.RUnlock()
	if err := mem.Apply(row, cells); err != nil {
		return 0, false, err
	}
	t.noteSeq(seq)
	t.Stats.Mutations.Add(1)
	if t.opts.AutoCompact && mem.ApproximateSize() >= t.opts.MemtableBytes {
		t.kickCompactor()
	}
	return ts, false, nil
}

// resolve turns mutations into cells with final timestamps. Timestamps are
// fixed before the commit-log append, so replay reproduces exactly what was
// applied.
func (t *Tablet) resolve(row string, muts []Mutation) ([]cell.Cell, int64, error) {
	if len(muts) == 0 {
		return nil, 0, ErrEmptyMutation
	}
	var cells []cell.Cell
	var maxTs int64
	counters := map[[2]string]int64{}
	stamp := func(explicit int64) int64 {
		ts := explicit
		if ts == 0 {
			ts = t.nextTs()
		} else {
			t.noteTs(ts)
		}
		if ts > maxTs {
			maxTs = ts
		}
		return ts
	}
	for _, m := range muts {
		var c cell.Cell
		switch m.Op {
		case OpSet:
			if err := t.checkFamily(m.Family); err != nil {
				return nil, 0, err
			}
			c = cell.Cell{
				Key:   cell.Key{Row: row, Family: m.Family, Qualifier: m.Qualifier, Timestamp: stamp(m.Timestamp), Kind: cell.KindPut},
				Value: m.Value,
			}
		case OpDeleteColumn:
			if err := t.checkFamily(m.Family); err != nil {
				return nil, 0, err
			}
			c.Key = cell.Key{Row: row, Family: m.Family, Qualifier: m.Qualifier, Timestamp: stamp(m.Timestamp), Kind: cell.KindDeleteColumn}
		case OpDeleteFamily:
			if err := t.checkFamily(m.Family); err != nil {
				return nil, 0, err
			}
			c.Key = cell.Key{Row: row, Family: m.Family, Timestamp: stamp(m.Timestamp), Kind: cell.KindDeleteFamily}
		case OpDeleteRow:
			c.Key = cell.Key{Row: row, Timestamp: stamp(m.Timestamp), Kind: cell.KindDeleteRow}
		case OpIncrement:
			if err := t.checkFamily(m.Family); err != nil {
				return nil, 0, err
			}
			id := [2]string{m.Family, m.Qualifier}
			base, seen := counters[id]
			if !seen {
				got, err := t.Read(row, ReadOptions{Columns: []ColumnFilter{{Family: m.Family, Qualifier: m.Qualifier}}})
				if err != nil {
					return nil, 0, err
				}
				if len(got) > 0 {
					if base, err = DecodeCounter(got[0].Value); err != nil {
						return nil, 0, err
					}
				}
			}
			next := base + m.Delta
			counters[id] = next
			c = cell.Cell{
				Key:   cell.Key{Row: row, Family: m.Family, Qualifier: m.Qualifier, Timestamp: stamp(0), Kind: cell.KindPut},
				Value: EncodeCounter(next),
			}
		default:
			return nil, 0, fmt.Errorf("tablet: unknown mutation op %d", m.Op)
		}
		if err := c.Key.Validate(); err != nil {
			return nil, 0, err
		}
		cells = append(cells, c)
	}
	return cells, maxTs, nil
}

func (t *Tablet) checkFamily(family string) error {
	if family == InternalFamily {
		return fmt.Errorf("%w: %q is reserved", ErrUnknownFamily, family)
	}
	if t.opts.Families == nil {
		return nil
	}
	if _, ok := t.opts.Families[family]; !ok {
		return fmt.Errorf("%w: %q", ErrUnknownFamily, family)
	}
	return nil
}

func (t *Tablet) kickCompactor() {
	select {
	case t.kick <- struct{}{}:
	default:
	}
}
