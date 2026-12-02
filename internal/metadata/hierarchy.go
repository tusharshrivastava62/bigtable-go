package metadata

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/lockservice"
)

// ErrStale is returned by a Source when the server it asked does not serve the
// requested tablet, which means the location it used is out of date.
var ErrStale = errors.New("metadata: server does not serve that tablet")

// ErrNoSuchTable is returned when METADATA has no tablet for a table.
var ErrNoSuchTable = errors.New("metadata: no such table")

// Source reads METADATA rows from a tablet server.
type Source interface {
	// Rows returns up to limit METADATA rows with keys at or after start from
	// the tablet that server serves and that contains start. Rows beyond the
	// end of that tablet are not returned, so a short or empty answer can mean
	// the answer is in the next METADATA tablet. If the server does not serve a
	// tablet containing start, Rows returns ErrStale.
	Rows(ctx context.Context, server string, start string, limit int) ([]Row, error)
}

// Entry is a cached tablet location.
type Entry struct {
	Table      string
	Start, End string
	Server     string
}

// Contains reports whether row falls in the tablet.
func (e Entry) Contains(row string) bool {
	return row >= e.Start && (e.End == "" || row < e.End)
}

// Locator finds the tablet server for a row using the hierarchy of Section 5.1
// and caches what it learns.
//
// A lookup that misses the cache costs up to three round trips: the lock
// service for the root tablet's address, the root tablet for the METADATA tablet,
// and that METADATA tablet for the user tablet. Locations are cached, and a
// stale one is discovered only when a request to it fails; the caller then calls
// Invalidate and the next lookup walks down again from the level that went stale.
// Each lookup prefetches neighbouring rows, as the paper does, so a client
// working through a range of rows rarely goes back to METADATA.
type Locator struct {
	lock lockservice.Store
	src  Source
	// Prefetch is how many METADATA rows one lookup reads. Default 8.
	Prefetch int

	mu   sync.Mutex
	root string
	meta tabletCache
	user map[string]*tabletCache

	Stats LocatorStats
}

// LocatorStats counts lookups, for tests and benchmarks.
type LocatorStats struct {
	Locates     atomic.Int64
	CacheHits   atomic.Int64
	LockReads   atomic.Int64
	RootReads   atomic.Int64
	MetaReads   atomic.Int64
	Invalidated atomic.Int64
}

// NewLocator returns a Locator that finds the root tablet through lock and
// reads METADATA through src.
func NewLocator(lock lockservice.Store, src Source) *Locator {
	return &Locator{lock: lock, src: src, Prefetch: 8, user: map[string]*tabletCache{}}
}

// Locate returns the tablet that serves row of table.
func (l *Locator) Locate(ctx context.Context, table, row string) (Entry, error) {
	l.Stats.Locates.Add(1)
	l.mu.Lock()
	var cache *tabletCache
	if table == MetadataTable {
		cache = &l.meta
	} else {
		cache = l.user[table]
	}
	if cache != nil {
		if e, ok := cache.find(row); ok {
			l.mu.Unlock()
			l.Stats.CacheHits.Add(1)
			return e, nil
		}
	}
	l.mu.Unlock()
	if table == MetadataTable {
		return l.locateMeta(ctx, row)
	}
	return l.locateUser(ctx, table, row)
}

// Invalidate drops a location that turned out to be wrong.
func (l *Locator) Invalidate(e Entry) {
	l.Stats.Invalidated.Add(1)
	l.mu.Lock()
	defer l.mu.Unlock()
	if e.Table == MetadataTable {
		l.meta.remove(e)
		if e.Start == "" {
			l.root = "" // the root tablet moved: read its address again
		}
		return
	}
	if c := l.user[e.Table]; c != nil {
		c.remove(e)
	}
}

const maxWalkSteps = 12

// rootServer returns the address of the server holding the root tablet.
func (l *Locator) rootServer(ctx context.Context) (string, error) {
	l.mu.Lock()
	r := l.root
	l.mu.Unlock()
	if r != "" {
		return r, nil
	}
	l.Stats.LockReads.Add(1)
	f, err := l.lock.Get(ctx, RootPath)
	if err != nil {
		return "", fmt.Errorf("metadata: reading the root tablet location: %w", err)
	}
	l.mu.Lock()
	l.root = string(f.Data)
	l.mu.Unlock()
	return string(f.Data), nil
}

func (l *Locator) dropRoot() {
	l.mu.Lock()
	l.root = ""
	l.mu.Unlock()
}

// locateMeta finds the METADATA tablet that serves key, by asking the root
// tablet.
func (l *Locator) locateMeta(ctx context.Context, key string) (Entry, error) {
	var lastErr error
	for step := 0; step < maxWalkSteps; step++ {
		if err := ctx.Err(); err != nil {
			return Entry{}, err
		}
		root, err := l.rootServer(ctx)
		if err != nil {
			return Entry{}, err
		}
		l.Stats.RootReads.Add(1)
		rows, err := l.src.Rows(ctx, root, LookupKey(MetadataTable, key), l.Prefetch)
		if err != nil {
			lastErr = err
			l.dropRoot() // maybe the root moved
			if !sleepCtx(ctx, backoff(step)) {
				return Entry{}, ctx.Err()
			}
			continue
		}
		var entries []Entry
		for _, r := range rows {
			d, err := ParseRow(r)
			if err != nil {
				return Entry{}, err
			}
			if d.Table != MetadataTable {
				break
			}
			if d.Start == "" {
				// The root tablet's location comes from the lock service, never
				// from its own row: updating that row requires finding the root
				// tablet, so a stale value there could not be corrected.
				d.Server = root
			}
			if d.Server == "" {
				break // not assigned yet; do not cache it
			}
			entries = append(entries, impliedStart(entries, Entry{Table: d.Table, Start: d.Start, End: d.End, Server: d.Server}))
		}
		if len(entries) == 0 {
			lastErr = fmt.Errorf("metadata: the root tablet has no assigned METADATA tablet for %q", key)
			if !sleepCtx(ctx, backoff(step)) {
				return Entry{}, ctx.Err()
			}
			continue
		}
		l.mu.Lock()
		l.meta.insert(entries)
		l.mu.Unlock()
		if !entries[0].Contains(key) {
			return Entry{}, fmt.Errorf("metadata: root tablet returned tablet [%q,%q) for key %q", entries[0].Start, entries[0].End, key)
		}
		return entries[0], nil
	}
	return Entry{}, fmt.Errorf("metadata: could not locate the METADATA tablet for %q: %w", key, lastErr)
}

// locateUser finds the tablet of a user table that serves row, by asking the
// METADATA tablet that holds its descriptor.
func (l *Locator) locateUser(ctx context.Context, table, row string) (Entry, error) {
	key := LookupKey(table, row)
	var lastErr error
	for step := 0; step < maxWalkSteps; step++ {
		if err := ctx.Err(); err != nil {
			return Entry{}, err
		}
		mt, err := l.locateMeta(ctx, key)
		if err != nil {
			return Entry{}, err
		}
		l.Stats.MetaReads.Add(1)
		rows, err := l.src.Rows(ctx, mt.Server, key, l.Prefetch)
		if err != nil {
			lastErr = err
			l.Invalidate(mt)
			if !sleepCtx(ctx, backoff(step)) {
				return Entry{}, ctx.Err()
			}
			continue
		}
		if len(rows) == 0 {
			// Nothing at or after key in this METADATA tablet, so the answer is
			// in the next one.
			if mt.End == "" {
				return Entry{}, fmt.Errorf("%w: %q", ErrNoSuchTable, table)
			}
			key = mt.End
			continue
		}
		var entries []Entry
		for _, r := range rows {
			d, err := ParseRow(r)
			if err != nil {
				return Entry{}, err
			}
			if d.Table != table {
				break
			}
			if d.Server == "" {
				break
			}
			entries = append(entries, impliedStart(entries, Entry{Table: d.Table, Start: d.Start, End: d.End, Server: d.Server}))
		}
		if len(entries) == 0 {
			first, perr := ParseRow(rows[0])
			if perr == nil && first.Table == table {
				// The tablet exists but has no server yet.
				lastErr = fmt.Errorf("metadata: tablet of %q containing %q is unassigned", table, row)
				if !sleepCtx(ctx, backoff(step)) {
					return Entry{}, ctx.Err()
				}
				continue
			}
			return Entry{}, fmt.Errorf("%w: %q", ErrNoSuchTable, table)
		}
		if !entries[0].Contains(row) {
			lastErr = fmt.Errorf("metadata: descriptor [%q,%q) does not contain %q", entries[0].Start, entries[0].End, row)
			l.Invalidate(mt)
			continue
		}
		l.mu.Lock()
		c := l.user[table]
		if c == nil {
			c = &tabletCache{}
			l.user[table] = c
		}
		c.insert(entries)
		l.mu.Unlock()
		return entries[0], nil
	}
	return Entry{}, fmt.Errorf("metadata: could not locate %q row %q: %w", table, row, lastErr)
}

// impliedStart sets a tablet's start row from the end of the tablet before it.
// A tablet's range is "from where the previous one ended", so a split needs only
// one new METADATA row (the left child's) and leaves the existing row, which now
// describes the right child, with a recorded start that is too small until it is
// tidied. The first row of a lookup has no predecessor here and keeps what its
// descriptor says; if that is stale, the request fails and the entry is
// evicted, which costs one round trip.
func impliedStart(prev []Entry, e Entry) Entry {
	if n := len(prev); n > 0 && prev[n-1].Table == e.Table && prev[n-1].End != "" {
		e.Start = prev[n-1].End
	}
	return e
}

func backoff(step int) time.Duration {
	d := time.Duration(step+1) * 5 * time.Millisecond
	if d > 100*time.Millisecond {
		d = 100 * time.Millisecond
	}
	return d
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// tabletCache holds non-overlapping tablet ranges of one table, ordered by
// start row.
type tabletCache struct {
	entries []Entry
}

func (c *tabletCache) find(row string) (Entry, bool) {
	i := sort.Search(len(c.entries), func(i int) bool { return c.entries[i].Start > row })
	if i == 0 {
		return Entry{}, false
	}
	e := c.entries[i-1]
	return e, e.Contains(row)
}

// insert adds entries, replacing any cached entry whose range overlaps one of
// them: the new information is newer.
func (c *tabletCache) insert(add []Entry) {
	for _, n := range add {
		kept := c.entries[:0:0]
		for _, e := range c.entries {
			if overlaps(e, n) {
				continue
			}
			kept = append(kept, e)
		}
		c.entries = append(kept, n)
	}
	sort.Slice(c.entries, func(i, j int) bool { return c.entries[i].Start < c.entries[j].Start })
}

func (c *tabletCache) remove(e Entry) {
	kept := c.entries[:0:0]
	for _, x := range c.entries {
		if x.Start == e.Start && x.End == e.End && x.Server == e.Server {
			continue
		}
		kept = append(kept, x)
	}
	c.entries = kept
}

// overlaps reports whether the row ranges of a and b intersect.
func overlaps(a, b Entry) bool {
	aEndsBeforeB := a.End != "" && a.End <= b.Start
	bEndsBeforeA := b.End != "" && b.End <= a.Start
	return !aEndsBeforeB && !bEndsBeforeA
}
