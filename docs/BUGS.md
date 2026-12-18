# Bugs found by breaking it

Each entry says what was wrong, which fault or check exposed it, and what
changed. Seeds refer to `internal/chaos` (`CHAOS_SEEDS=<n> go test -race
./internal/chaos`); a seed fixes the nemesis schedule and the clients'
operations, not the interleaving, so a replay may not fail the same way.

## Result

With every fix below, 100 consecutive seeds (203 to 302, 8 seconds each, with the
race detector) passed: 1.1 million operations, no linearizability violation, no
row unreadable after the faults stopped. Before the fixes about one seed in ten
failed.

## 1. A retried write could be applied twice

**Fault:** a response lost after the server applied the write (dropped
responses, `internal/faults`).

**What happened:** the client retried a write whose answer it never saw. For a
blind `Set` this can make a value reappear after another client overwrote it, a
history no ordering of the operations explains. For an `Increment` it adds twice.
The first version of the client therefore refused to retry increments at all,
which left them with no way to finish through a failure.

**Evidence:** with duplicate detection switched off, 200 increments through
dropped requests and responses left the counter at 261, 200 plus the 61 dropped
responses (`TestDroppedRequestsAndResponsesDoNotChangeACounter`).

**Fix:** every mutation carries a request ID. The tablet records it in a
reserved column family in the same commit-log record as the mutation, so the
record is as durable as the write: it survives a crash, a flush, a compaction,
a split and a move to another server. A retry that finds its marker returns the
original commit timestamp and changes nothing. Markers expire after a window
(default ten minutes). The client retries every mutation by default; `NoDedup`
restores the paper's behaviour.

## 2. A row delete erased the record of an applied request

**Fault:** found by `TestDedupMarkersAreInvisibleAndReserved` while writing the
fix above.

**What happened:** a `DeleteRow` covers every cell of the row older than it,
including the request markers, so a retry after the delete would have applied
again.

**Fix:** markers are exempt from row-delete coverage in the visibility rules.

## 3. The master sorted logs that held nothing to replay

**Fault:** a clean `Stop` of a server, with the race detector's timing
(`TestNoSortingWhenNothingNeedsReplaying`, failing in 2 of 20 runs before any
other change).

**What happened:** a master pass could read a tablet's descriptor from METADATA
just before the stopping server flushed it, see the tablet disappear from the
server, and reassign it using the old redo points. It then sorted a commit log
whose records had all been flushed. No data was at risk, because the new server
reads its own manifest, but the sort is the expensive part of recovery.

**Fix:** the master reads the tablet's row again at the point where it decides
what to sort.

## 4. A client gave up during a split

**Fault:** CPU load while tablets split (`TestTabletsSplitUnderLoad`, 4 failures
in 72 loaded runs).

**What happened:** on a wrong-tablet reply the client dropped its cache entry and
retried immediately. While METADATA still named the old server, as it can during
a split or move, all ten attempts were used within microseconds and the read
failed with "row is not served by this tablet". Nothing was lost; the test's
check hid that by counting an unreadable row as a missing one.

**Fix:** the first retry stays immediate, since a stale cache entry is the usual
cause; later ones back off. 0 failures in 96 loaded runs afterwards. The test now
reports whether a row was absent or unreadable.

## 5. A commit log could lose both writers for good

**Fault:** two torn log writes in one run (chaos seed 6: 3,526 writes finished
with their outcome unknown, against a few dozen on other seeds).

**What happened:** the log has two writers so that a slow or failing disk does
not stall it. A writer whose file failed was retired for the rest of the
server's life. After two failures the server still served reads and refused every
write.

**Fix:** a writer whose file failed abandons that segment, opens a new one, and
retries with a growing pause while the disk keeps refusing.
`TestLogRecoversAfterBothWritersFail` fails without it.

## 6. A failed batch failed every batch after it

**Fault:** found while testing the fix above.

**What happened:** the dispatcher kept the first `ErrFailed` and returned it for
every later batch, so a log whose writers had recovered still refused writes.
Whether the test passed depended on timing.

**Fix:** each batch gets four tries across the two writers and then fails by
itself. A disk that fails every write still returns `ErrFailed`
(`TestBothWritersFailing`).

## 7. A damaged frame length was taken for a torn tail, and acknowledged writes disappeared

**Fault:** corrupted reads of files (a bit flipped in about 2% of reads) during a
recovery. Chaos seeds 34, 37 and 50 each failed on five or more rows at once.

**What happened:** a crash can leave the last frame of a segment incomplete, and
the reader must drop that quietly: it was never acknowledged. The test for that
was that the frame claimed more bytes than the file had. A flipped bit in the
length of a frame in the middle of a segment satisfied it too, and the reader
dropped that frame and everything after it without an error. After a server was
killed, its tablets came back several acknowledged writes short.

**Fix:** the frame header carries a checksum of its own length. A whole header
that does not verify is reported as corruption (`ErrCorrupt`); only an intact
header that promises bytes that never arrived is a torn tail. A test cuts the
last frame at every byte and requires each cut to be dropped quietly, and
another damages a length in the middle and requires an error. The log format
changed with this fix; no log written before it can be read.

After the fix, chaos seeds 20 to 59 all passed, including the three above.

## 8. A read could return a cell of another row

**Fault:** none. It needs only concurrent writes and reads. Chaos seeds 46 and 60
failed early in the run, before the nemesis had done anything: a read of one row
returned a cell of a different row. The scan's lower-bound check later named the
source: the memtable.

**What happened:** the memtable's skip list is insert-only and read without
locks. The search for the first row at or after a key walked down the levels and
then read the successor of its last node once more. If a writer linked a new row
after that node in between, the new row could sort below the key, and the
iterator started there. The cell it returned belonged to a row the read had not
asked for. Writes were never affected.

**Fix:** the search returns the node it compared against the key at the lowest
level. `TestSeekNeverReturnsAKeyBelowItsTargetWhileRowsAreInserted` fails within
a few milliseconds without the fix. The scan also keeps its lower-bound check, so
a source that breaks the contract again produces an error that names the source,
not a wrong answer. The linearizability checker now treats a cell of another row
in a read as a violation.

## 9. The cost of a read or a write grew with the writes to its row

**Fault:** none; found by the YCSB benchmark (`internal/bench`). With keys chosen
by a Zipfian distribution, the one with the most traffic took about a tenth of
all requests. Workload F ran at about 200 operations a second with read-modify-write
latencies of 7 to 11 seconds at the 99.9th percentile, and workload B, 95% reads,
ran slower than random reads.

**What happened:** a row that is written often holds thousands of keys: every
version written since the memtable was last flushed, and one request marker per
mutation (bug 1) for ten minutes. A read decoded every key of the row to find the
newest version of the column it wanted, and the check for a repeated request
decoded them all again to find its own marker. Each write to the row also copied the
row's whole list of keys in the memtable.

**Fix:** a read moves past what it cannot use with a seek instead of decoding it:
past the markers, past the old versions of a column once its version limit is met,
and to the next column it asked for. A seek positions every source again, so a read
steps over a few keys first and seeks only after eight. Skipping inside a row
exposed a second fault, below. A read of a row with 3,000 versions and 3,000 markers
now makes 53 allocations (`TestReadsOfAHotRowDoNotWalkItsMarkers`); a randomized test
compares every skipping read with a full read filtered by hand
(`TestSkippingReadsMatchAFullRead`). YCSB F went from about 200 to about 4,600
operations a second. The copy a write makes of its row's key list is still there;
it is bounded by the memtable size, because a flush empties the list.

**The second fault.** The memtable's iterator takes a snapshot of a row when it
reaches it, which is what makes a read of a row atomic (Section 3). A seek inside
the row looked the row up again and could find a later write of it, so a read could
return one column from before a write and the next from after it. That was caught
at once by `TestRowAtomicityAcrossFlushes` (1,888 torn reads). The iterator now
answers a seek inside its row from the snapshot it already holds, and keeps a row
absent that was absent when it first looked: a row first written after the read
began would otherwise appear in the middle of it.

**The third.** My first version skipped a single marker with a seek as well, which
made a table scan about ten times slower (50,000 rows a second against 600,000),
because every row carries one marker and each seek positions every SSTable again. The
benchmark showed it within one run; the read now steps before it seeks.

**The fourth.** A fuzz test of the skipping read (`FuzzSkippingReads`) found that
it could seek over a family deletion. A deletion of a whole family is stored under
the empty qualifier, ordered among that column's versions by timestamp, so it can
sit after newer cells of the empty qualifier. A read of a named column in the
family seeks past the empty qualifier to reach it, and a read that had reached its
version limit in the empty qualifier seeks to the end of that column; either one
skipped a deletion that hides the column asked for, and the read returned a cell
that had been deleted. The read now steps through the empty qualifier instead of
seeking over it. The failing history is kept in
`internal/tablet/testdata/fuzz/FuzzSkippingReads`, and CI runs the fuzz target.

## Examined, not changed

**A request that outlives its server's lease.** A server can be stopped between
checking its lease and appending to its log, long enough for the master to
recover its tablets elsewhere, and then append to a log nobody reads. The client
is told the write failed (the server checks its lease again before replying).
`TestWriteAppendedByAZombieAfterRecoveryIsNeverReplayed` confirms that the late
record does not come back when the tablet is recovered again: the first recovery
sorts the log into segments that are not written to afterwards, and later
recoveries read those. The one path that would read the late record is the
fallback that reads an unsorted log when sorting fails. That window is narrow and
is not closed.
