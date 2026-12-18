package bench

import (
	"fmt"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
)

// RecoveryResult is the time a dead server's tablets took to come back.
type RecoveryResult struct {
	Rows            int `json:"rows"`
	TabletsLost     int `json:"tablets_lost"`
	MemtableBytes   int64
	RecordsReplayed int64 `json:"records_replayed"`
	UsedSortedLogs  bool  `json:"used_sorted_logs"`
	// All durations are in milliseconds, measured from the moment of the crash.
	DetectedMs    float64 `json:"detected_ms"`
	SortMs        float64 `json:"sort_ms"`
	LongestAssign float64 `json:"longest_assign_ms"`
	LongestReplay float64 `json:"longest_replay_ms"`
	AllReadableMs float64 `json:"all_readable_ms"`
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// Recovery loads the table, kills the tablet server with the most tablets, and
// measures how long until every row it served can be read again, with the
// master's own breakdown. The memtables are large, so most of the data is only
// in the dead server's commit log and recovery has to replay it.
func (b *Bench) Recovery() (RecoveryResult, error) {
	b.SequentialWrite()
	var victim int
	for i, s := range b.C.Servers {
		if len(s.Tablets()) > len(b.C.Servers[victim].Tablets()) {
			victim = i
		}
	}
	srv := b.C.Servers[victim]
	lost := srv.Tablets()
	id := srv.ID()
	res := RecoveryResult{Rows: b.Cfg.Rows, TabletsLost: len(lost), MemtableBytes: b.Cfg.MemtableBytes}
	if len(lost) == 0 {
		return res, fmt.Errorf("bench: no server holds a tablet")
	}
	// One row from each lost tablet: the row at its start, or the first row of
	// the table for the first tablet.
	probes := make([]string, len(lost))
	for i, t := range lost {
		probes[i] = t.Start
		if probes[i] == "" {
			probes[i] = rowKey(0)
		}
	}
	crash := time.Now()
	srv.Crash()
	deadline := crash.Add(2 * time.Minute)
	for _, p := range probes {
		for {
			if _, err := b.C.Client.Read(b.ctx, table, p, tablet.ReadOptions{}); err == nil {
				break
			}
			if time.Now().After(deadline) {
				return res, fmt.Errorf("bench: row %q still unreadable after 2 minutes", p)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	res.AllReadableMs = ms(time.Since(crash))

	m := b.C.ActiveMaster()
	if m == nil {
		return res, fmt.Errorf("bench: no active master")
	}
	first := true
	for _, e := range m.RecoveryEvents() {
		if e.DeadServer != id {
			continue
		}
		if d := ms(e.DetectedAt.Sub(crash)); first || d < res.DetectedMs {
			res.DetectedMs, first = d, false
		}
		res.SortMs = max(res.SortMs, ms(e.SortDuration))
		res.LongestAssign = max(res.LongestAssign, ms(e.AssignDuration))
		res.LongestReplay = max(res.LongestReplay, ms(e.ReplayDuration))
		res.RecordsReplayed += e.Replayed
		res.UsedSortedLogs = res.UsedSortedLogs || e.UsedSortedLogs
	}
	return res, nil
}
