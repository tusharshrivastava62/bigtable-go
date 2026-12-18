package master

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path"
	"sort"
	"sync"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/commitlog"
	pb "github.com/tusharshrivastava62/bigtable-go/internal/proto"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
)

// Recovering the tablets of a dead server (Section 6, commit-log implementation).
//
// A tablet server keeps one commit log for all its tablets. When it dies its
// tablets go to many other servers, and each needs only its own mutations from
// the dead server's log. If every one of them read the whole log, it would be
// read once per tablet. So before the tablets are assigned, the master divides
// the log into its segments and has the live servers sort them in parallel by
// (table, row, sequence number). A recovering tablet then finds its mutations
// contiguous, and reads them with an index lookup and a sequential read.

// RecoveryEvent records how one tablet was brought back from another server's
// log, with where the time went. The benchmarks report these.
type RecoveryEvent struct {
	Table, Start, End string
	// DeadServer is the ID of the server whose log was read.
	DeadServer string
	// DetectedAt is when the master noticed the server was gone.
	DetectedAt time.Time
	// SortDuration is how long sorting the dead server's log took, if the master
	// had to do it for this tablet; zero if it was already sorted.
	SortDuration time.Duration
	// AssignDuration is the whole TabletAssign request, which includes the replay.
	AssignDuration time.Duration
	ReplayDuration time.Duration
	Replayed       int64
	UsedSortedLogs bool
	// CompletedAt is when the tablet was serving and its location recorded.
	CompletedAt time.Time
}

// RecoveryEvents returns the recoveries the master has performed.
func (m *Master) RecoveryEvents() []RecoveryEvent {
	m.recMu.Lock()
	defer m.recMu.Unlock()
	return append([]RecoveryEvent(nil), m.recovery...)
}

func (m *Master) recordRecovery(e RecoveryEvent) {
	m.recMu.Lock()
	m.recovery = append(m.recovery, e)
	m.recMu.Unlock()
}

// logOwner returns the ID of the server a log directory belongs to.
func logOwner(dir string) string { return path.Base(dir) }

// logIsLive reports whether a live server is writing the log in dir.
func (m *Master) logIsLive(dir string) bool {
	for _, s := range m.servers {
		if s.logDir == dir {
			return true
		}
	}
	return false
}

// maxSeq returns the highest sequence number in a dead server's log. The log no
// longer changes, so the answer is remembered.
func (m *Master) maxSeq(dir string) uint64 {
	if v, ok := m.maxSeqs[dir]; ok {
		return v
	}
	v, err := commitlog.MaxSeq(m.cfg.FS, dir)
	if err != nil {
		return math.MaxUint64 // unreadable: assume it holds something
	}
	m.maxSeqs[dir] = v
	return v
}

// deadLogsToRecover returns the logs of dead servers that hold records this
// tablet has not yet flushed.
func (m *Master) deadLogsToRecover(redo map[string]uint64) []string {
	var dirs []string
	for dir, seq := range redo {
		if m.logIsLive(dir) {
			continue
		}
		if m.maxSeq(dir) > seq {
			dirs = append(dirs, dir)
		}
	}
	sort.Strings(dirs)
	return dirs
}

// ensureSorted makes sure the log in dir has been sorted, spreading the segments
// over the live servers. It returns how long that took, or zero if there was
// nothing to do. If it fails the tablet is still assigned and recovers by reading
// the whole log, which is slower but correct.
func (m *Master) ensureSorted(ctx context.Context, dir string) (time.Duration, error) {
	if commitlog.IsSorted(m.cfg.FS, dir) {
		return 0, nil
	}
	begin := time.Now()
	segs, err := commitlog.ListSegments(m.cfg.FS, dir)
	if err != nil {
		return 0, err
	}
	if len(segs) == 0 {
		return 0, nil
	}
	var todo []string
	for _, s := range segs {
		if f, err := m.cfg.FS.Open(commitlog.SortedSegmentPath(dir, s) + ".idx"); err == nil {
			f.Close()
			continue // sorted already, by an earlier attempt
		}
		todo = append(todo, s)
	}
	servers := m.sortedServers()
	if len(servers) == 0 {
		return 0, errors.New("master: no live server to sort a log")
	}
	// Segment i goes to server i mod n, so the work is spread evenly and the same
	// way every time. If a server cannot do its segment, another tries.
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		failure error
	)
	for i := range servers {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := i; j < len(todo); j += len(servers) {
				var err error
				for attempt := 0; attempt < len(servers); attempt++ {
					err = m.sortRPC(ctx, servers[(i+attempt)%len(servers)], dir, todo[j])
					if err == nil {
						break
					}
				}
				if err != nil {
					mu.Lock()
					if failure == nil {
						failure = fmt.Errorf("sorting %s: %w", todo[j], err)
					}
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	if failure != nil {
		return time.Since(begin), failure
	}
	if err := commitlog.MarkSorted(m.cfg.FS, dir, segs); err != nil {
		return time.Since(begin), err
	}
	m.Stats.LogsSorted.Add(1)
	return time.Since(begin), nil
}

func (m *Master) sortRPC(ctx context.Context, s *serverState, dir, segment string) error {
	tc, err := m.admin(s.addr)
	if err != nil {
		return err
	}
	actx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	_, err = tc.SortLogSegment(actx, &pb.SortLogSegmentRequest{
		Src: dir + "/" + segment, Dst: commitlog.SortedSegmentPath(dir, segment), MasterToken: m.token.Load(),
	})
	return err
}

// ---- log retention -----------------------------------------------------------------

// TrimReport says what TrimLogs removed.
type TrimReport struct {
	SegmentsRemoved int // from logs of live servers
	LogsRemoved     int // whole logs of dead servers nothing needs any more
}

// TrimLogs deletes commit log that nothing needs. A record is needed until every
// tablet whose manifest lists its log has flushed past it, so for each log the
// lowest redo point among those tablets says how much is dead weight. A live
// server is asked to delete its closed segments below that point; a dead
// server's log is deleted whole once every tablet has flushed past all of it
// (Section 6: log files are discarded when no tablet needs them).
func (m *Master) TrimLogs(ctx context.Context) (TrimReport, error) {
	var rep TrimReport
	if err := m.guard(); err != nil {
		return rep, err
	}
	// The lowest redo point of each log over every tablet that lists it.
	lowest := map[string]uint64{}
	note := func(redo map[string]uint64) {
		for dir, seq := range redo {
			if cur, ok := lowest[dir]; !ok || seq < cur {
				lowest[dir] = seq
			}
		}
	}
	if man, ok, err := tablet.NewFileStore(m.cfg.FS, "root/MANIFEST").Load(); err != nil {
		return rep, err
	} else if ok {
		note(man.Redo)
	}
	for _, rng := range [][2]string{{"", metadataRootEnd}, {metadataRootEnd, ""}} {
		descs, err := m.scanDescriptors(ctx, rng[0], rng[1])
		if err != nil {
			return rep, err
		}
		for _, d := range descs {
			note(d.Redo)
		}
	}

	m.opMu.Lock()
	servers := map[string]*serverState{}
	for _, s := range m.servers {
		servers[s.logDir] = s
	}
	m.opMu.Unlock()

	owners, err := m.cfg.FS.Dirs("logs")
	if err != nil {
		return rep, err
	}
	for _, o := range owners {
		dir := "logs/" + o
		min, referenced := lowest[dir]
		if s, live := servers[dir]; live {
			if !referenced {
				min = math.MaxUint64 // no tablet lists it: every closed segment is dead
			}
			tc, err := m.admin(s.addr)
			if err != nil {
				continue
			}
			resp, err := tc.TrimLog(ctx, &pb.TrimLogRequest{MinSeq: min, MasterToken: m.token.Load()})
			if err == nil {
				rep.SegmentsRemoved += len(resp.Removed)
			}
			continue
		}
		// A dead server's log.
		if referenced {
			m.opMu.Lock()
			max := m.maxSeq(dir)
			m.opMu.Unlock()
			if min < max {
				continue // some tablet has yet to flush what it holds
			}
		} else if !m.oldEnough(dir) {
			continue
		}
		if err := commitlog.RemoveLog(m.cfg.FS, dir); err == nil {
			rep.LogsRemoved++
			m.opMu.Lock()
			delete(m.maxSeqs, dir)
			m.opMu.Unlock()
		}
	}
	m.Stats.LogSegmentsTrimmed.Add(int64(rep.SegmentsRemoved))
	m.Stats.LogsRemoved.Add(int64(rep.LogsRemoved))
	return rep, nil
}

// oldEnough reports whether nothing in a log directory is newer than the grace
// period, which keeps a log that was just created from being mistaken for
// abandoned.
func (m *Master) oldEnough(dir string) bool {
	names, err := m.cfg.FS.List(dir)
	if err != nil {
		return false
	}
	cutoff := time.Now().Add(-m.cfg.GCGrace)
	for _, n := range names {
		if mt, err := m.cfg.FS.ModTime(dir + "/" + n); err != nil || mt.After(cutoff) {
			return false
		}
	}
	return true
}

const metadataRootEnd = "\x02"
