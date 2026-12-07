package commitlog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	"github.com/tusharshrivastava62/bigtable-go/internal/gfs"
)

const (
	// DefaultSegmentSize is the 64MB segment size from Section 6.
	DefaultSegmentSize = 64 << 20
	// DefaultSwitchTimeout is how long a batch may sit on the active writer
	// before the other writer takes over.
	DefaultSwitchTimeout = 500 * time.Millisecond
)

var (
	// ErrClosed is returned by Append after Close.
	ErrClosed = errors.New("commitlog: closed")
	// ErrFailed is returned when both log writers have failed.
	ErrFailed = errors.New("commitlog: both log writers failed")
)

// Options configures a Log.
type Options struct {
	// SegmentSize is the size at which a writer starts a new segment file.
	SegmentSize int64
	// SwitchTimeout is how long a group commit may take before the log
	// switches to its other writer.
	SwitchTimeout time.Duration
	// NoSync skips fsync. Only for measuring what fsync costs.
	NoSync bool
}

// Stats counts log activity.
type Stats struct {
	Records  atomic.Int64
	Batches  atomic.Int64
	Syncs    atomic.Int64
	Switches atomic.Int64
}

// Log is the single commit log of a tablet server. Appends from many
// goroutines are combined into group commits, so one fsync covers many
// mutations (Section 5.3).
//
// Section 6 describes the other half of the design. Writes to a GFS file can
// stall for reasons unrelated to this server: a crashed chunkserver, a
// congested network path. To keep a stall from blocking every mutation, the
// log has two writers, each with its own file, and only one is active at a
// time. If a batch takes longer than SwitchTimeout, the other writer becomes
// active and writes the batch again. Whichever write is synced first
// acknowledges it. The same record can end up in both files; sequence numbers
// let replay drop the copy.
type Log struct {
	fs   gfs.FS
	dir  string
	opts Options

	seqMu   sync.Mutex
	nextSeq uint64
	closed  bool
	reqs    chan *request

	segCounter atomic.Uint64
	segMu      sync.Mutex
	segMax     map[string]uint64 // highest sequence number in each closed segment
	lanes      [2]*lane
	active     int // owned by the dispatcher goroutine

	wg    sync.WaitGroup
	Stats Stats
}

type request struct {
	enc  []byte
	done chan error
}

// batch is one group commit. complete is idempotent: the first writer to
// finish wins, and later ones are no-ops.
type batch struct {
	maxSeq uint64
	frame  []byte
	reqs   []*request
	once   sync.Once
	done   chan struct{}
	failed chan struct{} // a writer gave up on this batch
	err    error
}

func (b *batch) complete(err error) {
	b.once.Do(func() {
		b.err = err
		close(b.done)
	})
}

func (b *batch) isDone() bool {
	select {
	case <-b.done:
		return true
	default:
		return false
	}
}

// Open opens the log in dir, creating it if needed. Existing segments are read
// to find the next sequence number; they are left untouched, and new records go
// to new segments.
func Open(fs gfs.FS, dir string, opts Options) (*Log, error) {
	if opts.SegmentSize <= 0 {
		opts.SegmentSize = DefaultSegmentSize
	}
	if opts.SwitchTimeout <= 0 {
		opts.SwitchTimeout = DefaultSwitchTimeout
	}
	if err := fs.MkdirAll(dir); err != nil {
		return nil, err
	}
	names, err := ListSegments(fs, dir)
	if err != nil {
		return nil, err
	}
	var maxSeq, maxSeg uint64
	segMax := map[string]uint64{}
	for _, n := range names {
		id, _ := parseSegmentName(n)
		if id > maxSeg {
			maxSeg = id
		}
		res, err := ReadSegment(fs, dir+"/"+n)
		if err != nil {
			return nil, err
		}
		for _, r := range res.Records {
			if r.Seq > maxSeq {
				maxSeq = r.Seq
			}
			if r.Seq > segMax[n] {
				segMax[n] = r.Seq
			}
		}
		if _, ok := segMax[n]; !ok {
			segMax[n] = 0
		}
	}
	l := &Log{
		fs: fs, dir: dir, opts: opts,
		nextSeq: maxSeq + 1,
		reqs:    make(chan *request, 4096),
		segMax:  segMax,
	}
	l.segCounter.Store(maxSeg)
	for i := range l.lanes {
		l.lanes[i] = &lane{log: l, in: make(chan *batch)}
		l.wg.Add(1)
		go l.lanes[i].run()
	}
	l.wg.Add(1)
	go l.dispatch()
	return l, nil
}

// Append durably logs one row mutation and returns its sequence number. It
// blocks until the record's batch has been synced.
func (l *Log) Append(table, row string, cells []cell.Cell) (uint64, error) {
	enc, err := encodeRecord(Record{Table: table, Row: row, Cells: cells})
	if err != nil {
		return 0, err
	}
	req := &request{enc: enc, done: make(chan error, 1)}

	l.seqMu.Lock()
	if l.closed {
		l.seqMu.Unlock()
		return 0, ErrClosed
	}
	seq := l.nextSeq
	l.nextSeq++
	putSeq(enc, seq)
	// Sending under the lock keeps channel order equal to sequence order.
	l.reqs <- req
	l.seqMu.Unlock()

	return seq, <-req.done
}

// LastSeq returns the highest sequence number assigned so far.
func (l *Log) LastSeq() uint64 {
	l.seqMu.Lock()
	defer l.seqMu.Unlock()
	return l.nextSeq - 1
}

// Close finishes pending appends and closes the log files.
func (l *Log) Close() error {
	l.seqMu.Lock()
	if l.closed {
		l.seqMu.Unlock()
		return nil
	}
	l.closed = true
	close(l.reqs)
	l.seqMu.Unlock()

	l.wg.Wait()
	var first error
	for _, ln := range l.lanes {
		if ln.file != nil {
			if err := ln.file.Close(); err != nil && first == nil {
				first = err
			}
			l.noteClosed(ln.segName, ln.segMax)
		}
	}
	return first
}

// dispatch turns the stream of appends into group commits.
func (l *Log) dispatch() {
	defer l.wg.Done()
	defer func() {
		for _, ln := range l.lanes {
			close(ln.in)
		}
	}()
	for first := range l.reqs {
		reqs := []*request{first}
		size := len(first.enc)
	drain:
		for size < softBatchBytes {
			select {
			case r, ok := <-l.reqs:
				if !ok {
					break drain
				}
				reqs = append(reqs, r)
				size += len(r.enc)
			default:
				break drain
			}
		}
		var err error
		{
			encs := make([][]byte, len(reqs))
			for i, r := range reqs {
				encs[i] = r.enc
			}
			var maxSeq uint64
			for _, e := range encs {
				if q := binary.LittleEndian.Uint64(e[seqOffset:]); q > maxSeq {
					maxSeq = q
				}
			}
			b := &batch{
				maxSeq: maxSeq,
				frame:  buildFrame(encs), reqs: reqs,
				done: make(chan struct{}), failed: make(chan struct{}, 2),
			}
			err = l.commit(b)
			if err == nil {
				l.Stats.Batches.Add(1)
				l.Stats.Records.Add(int64(len(reqs)))
			}
		}
		for _, r := range reqs {
			r.done <- err
		}
	}
}

// commit hands a batch to the active writer and waits for it to be synced,
// switching writers if it takes too long or the writer fails.
func (l *Log) commit(b *batch) error {
	failures := 0
	for {
		w := l.lanes[l.active]
		if w.broken.Load() {
			if l.lanes[1-l.active].broken.Load() {
				return fmt.Errorf("%w: %v / %v", ErrFailed, l.lanes[0].lastErr(), l.lanes[1].lastErr())
			}
			l.active = 1 - l.active
			continue
		}
		select {
		case w.in <- b:
		case <-b.done:
			return b.err
		}
		timer := time.NewTimer(l.opts.SwitchTimeout)
		select {
		case <-b.done:
			timer.Stop()
			return b.err
		case <-b.failed:
			timer.Stop()
			// A lane whose write failed starts a new segment and may be back in
			// service at once, so a disk that fails every write would send the
			// batch round for ever. Two failures per lane is enough to give up on
			// this batch; the next one tries again.
			if failures++; failures >= 4 {
				return fmt.Errorf("%w: %v / %v", ErrFailed, l.lanes[0].lastErr(), l.lanes[1].lastErr())
			}
		case <-timer.C:
			// The active writer is slow. The batch stays queued there and may
			// still complete; the other writer takes over from here.
			l.Stats.Switches.Add(1)
			l.active = 1 - l.active
		}
	}
}

// lane is one of the two log writers.
type lane struct {
	log     *Log
	in      chan *batch
	file    gfs.WriteFile
	size    int64
	segName string
	segMax  uint64 // highest sequence number written to the current segment
	broken  atomic.Bool
	errMu   sync.Mutex
	err     error
}

func (w *lane) lastErr() error {
	w.errMu.Lock()
	defer w.errMu.Unlock()
	return w.err
}

func (w *lane) run() {
	defer w.log.wg.Done()
	for b := range w.in {
		if b.isDone() {
			continue // the other writer already finished this batch
		}
		if err := w.write(b); err != nil {
			w.errMu.Lock()
			w.err = err
			w.errMu.Unlock()
			w.broken.Store(true)
			b.failed <- struct{}{}
			w.heal()
			continue
		}
		b.complete(nil)
	}
}

// write appends a frame to the lane's current segment and syncs it. A write
// error leaves the file in an unknown state, so the lane is retired rather than
// retried.
func (w *lane) write(b *batch) error {
	l := w.log
	frame := b.frame
	if w.file == nil || w.size >= l.opts.SegmentSize {
		if err := w.roll(); err != nil {
			return err
		}
	}
	if _, err := w.file.Write(frame); err != nil {
		return err
	}
	w.size += int64(len(frame))
	if b.maxSeq > w.segMax {
		w.segMax = b.maxSeq
	}
	if !l.opts.NoSync {
		if err := w.file.Sync(); err != nil {
			return err
		}
		l.Stats.Syncs.Add(1)
	}
	return nil
}

// heal gets a lane that failed a write going again. A failed write leaves its
// segment in an unknown state, so the segment is closed and left as it is (a
// reader stops at a damaged frame) and the lane starts a new one. While the disk
// keeps refusing, the lane stays broken and retries with a growing pause. If
// both lanes are broken, appends fail; as soon as one heals, they succeed.
func (w *lane) heal() {
	l := w.log
	if w.file != nil {
		w.file.Close()
		w.file = nil
		l.noteClosed(w.segName, w.segMax)
	}
	pause := 5 * time.Millisecond
	for {
		if l.isClosed() {
			return
		}
		err := w.roll()
		if err == nil {
			w.broken.Store(false)
			return
		}
		w.errMu.Lock()
		w.err = err
		w.errMu.Unlock()
		time.Sleep(pause)
		if pause < 250*time.Millisecond {
			pause *= 2
		}
	}
}

func (l *Log) isClosed() bool {
	l.seqMu.Lock()
	defer l.seqMu.Unlock()
	return l.closed
}

func (w *lane) roll() error {
	l := w.log
	if w.file != nil {
		if err := w.file.Close(); err != nil {
			return err
		}
		w.file = nil
		l.noteClosed(w.segName, w.segMax)
	}
	name := segmentName(l.segCounter.Add(1))
	f, err := l.fs.OpenAppend(l.dir + "/" + name)
	if err != nil {
		return err
	}
	if err := l.fs.SyncDir(l.dir); err != nil {
		f.Close()
		return err
	}
	w.file, w.size, w.segName, w.segMax = f, 0, name, 0
	return nil
}

func putSeq(enc []byte, seq uint64) {
	for i := 0; i < 8; i++ {
		enc[seqOffset+i] = byte(seq >> (8 * i))
	}
}

// Remove deletes a segment file once every tablet has flushed past it.
func (l *Log) Remove(segment string) error { return l.fs.Remove(l.dir + "/" + segment) }

// Segments lists the segment files in the log directory, oldest first.
func (l *Log) Segments() ([]string, error) { return ListSegments(l.fs, l.dir) }

// Dir returns the directory holding the log's segments.
func (l *Log) Dir() string { return l.dir }

func (l *Log) noteClosed(segment string, maxSeq uint64) {
	l.segMu.Lock()
	l.segMax[segment] = maxSeq
	l.segMu.Unlock()
}

// TrimTo deletes the closed segments whose records all have sequence numbers at
// or below minSeq, and returns their names. The caller passes the lowest redo
// point of any tablet that still needs this log: every record at or below it is
// already in an SSTable. The segments being written are never touched.
func (l *Log) TrimTo(minSeq uint64) ([]string, error) {
	l.segMu.Lock()
	var victims []string
	for name, max := range l.segMax {
		if max <= minSeq {
			victims = append(victims, name)
		}
	}
	l.segMu.Unlock()
	sort.Strings(victims)
	var removed []string
	for _, name := range victims {
		if err := l.fs.Remove(l.dir + "/" + name); err != nil {
			return removed, err
		}
		// A sorted copy of a deleted segment is no use, and its presence would
		// make the sorted set look complete for the wrong segments.
		l.fs.Remove(SortedSegmentPath(l.dir, name))
		l.fs.Remove(SortedSegmentPath(l.dir, name) + ".idx")
		l.segMu.Lock()
		delete(l.segMax, name)
		l.segMu.Unlock()
		removed = append(removed, name)
	}
	return removed, nil
}
