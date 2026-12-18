# Design notes

One entry per component: the decision, and the part of Chang et al. (OSDI
2006) it comes from. "Section 6" subsections are unnumbered in the OSDI
version; they are cited here by title.

## Key encoding (`internal/cell`, Section 2)

A cell is addressed by (row, column, timestamp). Every key is stored as one
byte string whose plain `bytes.Compare` order is the order the paper requires:
rows ascending, columns ascending within a row, versions newest first within a
column.

Strings are escaped (`0x00` becomes `0x00 0xFF`) and terminated with
`0x00 0x01`, so the encoding of a row is never a prefix of another row's
encoding and arbitrary byte strings sort correctly. Timestamps are written as
the bitwise inverse of the sign-flipped value so a larger timestamp sorts
first.

Deletions are cells too. A row delete has empty family and qualifier, so it
sorts ahead of everything in its row; a family delete has an empty qualifier, so
it sorts ahead of its family's columns. A reader walking a row therefore meets a
tombstone before the cells it suppresses and can drop them as it goes. Deletes
carry a timestamp and suppress everything at or below it, which is what lets a
later write to the same column survive an earlier delete.

## File system (`internal/gfs`, Section 4)

The paper keeps SSTables and commit logs in GFS so that any tablet server can
read a dead server's files. This implementation does not build GFS. All file
access goes through the `FS` interface, and the `Local` implementation is one
directory shared by every process in the cluster. That keeps the property the
recovery protocol relies on. Tests can wrap the interface to inject failures.

`Rename` syncs the parent directory, and `SyncDir` exists for newly created
files, because a file is not guaranteed to survive a crash until its directory
entry is durable.

## SSTable (`internal/sstable`, Section 4)

Layout: data blocks, Bloom filter block, index block, footer. A data block is a
run of entries (target 64KB) followed by its CRC-32C. The index holds each
block's last key, offset and length and is read into memory when the file is
opened, so a lookup is a binary search in memory plus one block read, as the
paper describes.

Every block is checksummed and the reader verifies the checksum on each read;
Section 9 lists checksumming as a fix for corruption seen in production. The
footer has its own checksum and a magic number. `Open` validates that block
ranges are in bounds and ordered, so a damaged file fails cleanly instead of
panicking. The decoder has a fuzz test.

The writer builds the file under a temporary name and renames it into place, so
a crash never leaves a half-written SSTable with its final name.

## Bloom filter (`internal/sstable/bloom.go`, Section 6, Bloom filters)

One filter per SSTable, hashed with xxhash and probed by double hashing. It
answers "might this SSTable hold anything for this row or column?" so a read for
a missing row skips the disk.

The filter also records row deletions and family deletions. Without that, a read
for a specific column could be skipped by a filter that has no entry for the
column, while the SSTable holds a row delete that should hide an older value in
another file. `MayContainColumn` is therefore true when the column, its family's
delete marker, or the row's delete marker is present. The false-positive rate
measures 0.97% against a 1% target on the test data.

## Memtable (`internal/memtable`, Section 5.3 and Section 6, exploiting immutability)

Rows live in an insert-only skip list. Each row is an immutable sorted slice of
cells behind an atomic pointer. A mutation copies the row, applies the whole
mutation to the copy and swaps the pointer. This is the paper's copy-on-write
memtable row: readers take no locks, and a reader sees all of a row mutation or
none of it, which is what makes single-row operations atomic.

The cost is a copy per write proportional to the row's width. Rows are never
unlinked (deletes are tombstones), which is what keeps lock-free reads simple.
Writers are serialized by a mutex; the commit log serializes them anyway.

An iterator reads each row from one snapshot but does not give a consistent view
across rows. Bigtable only promises atomicity per row (Section 3).

## Commit log (`internal/commitlog`, Section 5.3 and Section 6, commit-log implementation)

One log per tablet server, shared by all its tablets, as in the paper. Appends
from many goroutines are combined into group commits so one fsync covers many
mutations.

A frame holds one batch and has a single CRC. A batch is acknowledged only after
the whole frame is synced, so a crash can tear at most the last frame of a
segment. The reader tolerates a bad last frame and treats a bad frame anywhere
else as corruption, rather than guessing. One limit: a corrupted length field
in the last 8MB of a file looks like a torn tail.

Two writers, each with its own file, implement the paper's answer to slow GFS
writes. If a batch takes longer than the switch timeout, the other writer
becomes active and writes the batch again; whichever sync finishes first
acknowledges it. That can leave a record in both files. Records carry sequence
numbers and replay drops duplicates. A write error retires the writer instead of
retrying on the same file, because the state of the file after a failed fsync is
unknown.

`SortSegment` is the recovery step from the same section. It orders a segment by
(table, row, sequence number), so a recovering server finds its tablet's
mutations contiguous instead of scanning every other tablet's records. Stage 4
wires it into tablet recovery.

## Tablet (`internal/tablet`, Section 5)

A tablet owns a row range of one table and holds a memtable, a list of
SSTables and a redo point into the server's commit log.

**Write path.** A mutation takes a striped row lock, resolves its operations to
cells with final timestamps, appends them to the commit log, and applies them
to the memtable. Timestamps are fixed before the log append so replay
reproduces exactly what was applied. The row lock is held across both steps; if
it were not, two writers to the same row could be logged in one order and
applied in the other, and replay would then disagree with what readers saw.

**Write barrier.** A memtable freeze must not happen between a write's log
append and its memtable apply. Writes hold a read lock from append to apply and
a flush takes the write lock to freeze. Without it: write A is logged with
sequence 1 and stalls, write B is logged with sequence 2 and completes, a flush
sets the redo point to 2, and A then lands in the new memtable. After a crash,
replay starts after sequence 2 and A is gone. `TestWriteBarrierProtectsRedoPoint`
reproduces exactly this; it fails if the barrier is removed.

**Timestamps.** Tablet-assigned timestamps are microseconds and strictly
increase, seeded from the highest timestamp replayed, so a delete followed by a
write in the same row always orders correctly even if the wall clock stalls or
steps back. Within one mutation they follow operation order: "delete the
column, then set it" leaves the value visible.

**Read path.** A read is a merge of the memtable, any memtable being flushed
and the SSTables, newest source first, with duplicate keys resolved to the
newest. For a point read the SSTable's Bloom filter is consulted first and the
file is left out of the merge if it rules the row (or column) out.

**Deletion semantics.** One state machine (`visibility.go`) decides what is live
and is shared by reads and compactions, so they cannot disagree. Keys arrive in
encoded order, so every deletion that could hide a cell at timestamp t has been
seen before the cell. A row, family or column delete hides everything at or
below its timestamp. Garbage-collection policies (keep n versions, keep
versions younger than an age) are applied in the same place, so a read never
shows a version a compaction would drop.

**Compactions.** Minor, merging and major are one function over a run of
SSTables, with the memtable optionally included and deletions optionally
dropped. A compaction builds the new SSTable aside, saves the manifest, and
only then swaps the in-memory version, so a crash leaves either the old
SSTables plus the log or the new one. A merging compaction that includes the
memtable must start at the newest SSTable; otherwise the memtable's data would
be ordered below SSTables that are older than it. Replaced SSTables stay on disk
for the master's mark-and-sweep (Section 6, exploiting immutability); readers
hold reference counts so a file is closed only after its last reader finishes.

**Major compaction and old timestamps.** A deletion hides data by timestamp, not
by file age. Once a major compaction drops the deletion entry, a client write
with an explicit timestamp at or below it becomes visible. Tablet-assigned
timestamps always increase, so only clients that supply old timestamps can see
this. It is recorded in a test so the behavior is deliberate.

**Pluggable policy.** What to compact and when is a `Policy` interface. The
default `PaperPolicy` follows Section 5.4: minor compaction when the memtable
fills, merging when SSTables accumulate, major on an interval. Stage 6 plugs in
other policies to compare write and read amplification.

**Manifest.** The SSTable list and redo point are saved to a checksummed file,
replaced atomically. The METADATA table holds the same information in Stage 3,
behind the same `ManifestStore` interface.

**Increment and read-modify-write.** An increment reads the committed value
under the row lock and writes the sum, so concurrent increments never lose an
update. `ReadModifyWrite` runs a caller's function on the row's current cells
under the same lock. Both rest on single-row atomicity, which is all Bigtable
promises.

**Limits.** A column delete removes every version up to a timestamp; a delete of
a time range with a lower bound is not supported. Recovery replays the whole
log for each tablet, which Stage 4 replaces with the sorted-segment path.

## Lock service (`internal/lockservice`, Section 4, the Chubby divergence)

The paper depends on Chubby for four things: at most one active master, tablet
server discovery and death, the root tablet's bootstrap location, and schema and
access-control data. This package offers sessions, exclusive locks, small
(optionally ephemeral) files and watches, which is what those four jobs need.
The rest of the system talks to the `Store` interface only.

**Replacing Chubby with Raft.** `RaftNode` runs the lock service as a Raft
group embedded in the Bigtable processes (`hashicorp/raft`) instead of a
separate five-replica Paxos service. It was chosen over `etcd/raft` because the
latter is only the consensus core, so transport, log storage and snapshots would
be written by hand, and because hashicorp ships an in-memory transport that
makes partition tests straightforward. `LocalStore` applies the same commands
without replication, as the baseline for Stage 6.

**A deterministic state machine.** Applying the same log in the same order gives
the same state on every replica, and the machine never reads a clock. Every
command carries a timestamp from the node that proposed it. The machine keeps a
logical clock that is the maximum timestamp seen, and a lease runs to that clock
plus the session's TTL. `TestReplicasAgree` applies random command sequences,
with time sometimes stepping backwards, to two replicas and to one restored from
a snapshot partway through, and requires identical results and identical state.

**Expiry is a command.** The leader notices a lapsed lease and proposes an
expiry, but the state machine only honors it if the logical clock has reached
the deadline when it is applied. So a renewal committed first saves the session
and one committed after the expiry is refused, the same way on every replica.

**Leader change.** A new leader first commits a barrier, so everything the old
leader acknowledged has been applied before it serves a read. It then continues
the logical clock from where the old leader's stopped and commits a takeover
that restarts every lease. Without that, the time spent electing a leader would
count against clients that could not have renewed. Removing the takeover makes
`TestElectionDoesNotExpireSessions` fail.

**Fencing.** A lock's token is the Raft log index at which it was acquired, so
tokens are unique and a later holder always has a larger one. A write can carry
a `Fence`, and the state machine refuses it unless the lock is still held with
that token. A master that was paused past its lease and has not noticed is
refused when it tries to write (`TestFencingRefusesAZombieMaster`).

**Client lease safety.** The client treats a renewal sent at time t as good
until t + 0.9 TTL. The server stamps the renewal after it arrives, so it holds
the session at least until t + TTL. Whenever the server could hand a lock to
someone else, the client has already declared the session lost.
`TestClientExpiresBeforeServer` measures this. Tablet servers and the master
check `Session.Valid` before acting.

**Reads.** A read waits for the leader to finish taking over, then confirms with
a quorum that it is still the leader. A leader that has been cut off keeps
believing it is the leader until its lease runs out, so without that step it
could serve stale state; `TestCutOffLeaderDoesNotServeUnverifiedReads` fails
without it.

**Watches.** A watch delivers events under a path from the leader. A consumer
that falls behind has its channel closed rather than slowing the state machine,
and `ClusterClient` reconnects across leader changes and sends an `EventResync`.
Events in the gap are not replayed, so a consumer reacts to a resync by reading
the state again. The master will list the servers directory on a resync.

**Ambiguous retries.** A command that fails with a leadership error may have
committed. The operations tolerate a retry: `TryLock` and `KeepAlive` are
idempotent, `Put` can be conditional on a version, and a repeated `OpenSession`
only leaves a session that expires by itself.

**What it costs.** A first measurement, with in-memory transport and storage so
it isolates consensus from disk and network: a Put takes about 58 µs replicated
against 0.4 µs unreplicated, a read confirmed with a quorum about 20 µs against
0.15 µs, and a keep-alive about 54 µs, because each renewal is a log entry. This
is the metadata write cost that the divergence adds. Stage 6 measures it with
real storage and network.

**Limits.** Each keep-alive goes through the log, which is fine for tens of
servers and is the first thing to change at scale. Watches are served by the
leader only. There are no access-control lists. A wall-clock jump on the leader
cannot expire sessions, because the leader uses a clock anchored to the
monotonic clock.

## Serving path (`internal/metadata`, `tabletserver`, `client`, `cluster`; Sections 5.1 to 5.3)

**METADATA and the three-level hierarchy.** A client finds a row's tablet
without asking the master. The lock service holds the root tablet's address; the
root tablet holds the locations of the METADATA tablets; each METADATA tablet
holds the locations of a set of user tablets. A row of METADATA describes one
tablet, and its key encodes the tablet's table and end row. To find the tablet
that serves row r of table T, scan METADATA from the key for (T, r + `\x00`)
and take the first row: the smallest end row above r. An unbounded tablet sorts
after every bounded one of its table, so a single seek always has an answer.

Keys begin with a class byte so that every descriptor of a METADATA tablet sorts
before every descriptor of a user tablet. The root tablet's range is therefore
["", `\x02`): it holds exactly the METADATA tablets' descriptors, is small, and
never needs to split, which is what the paper requires of it.

**Lookups and the cache.** A cold lookup costs three round trips (lock service,
root tablet, METADATA tablet) and prefetches several neighbouring descriptors,
so a client working through a range rarely returns to METADATA. A stale location
is found out only when a request to it fails. The client then evicts the entry
and looks again, walking down from whichever level went stale. A METADATA read
that comes back empty means the answer is in the next METADATA tablet, and the
lookup continues there.

**The root's location comes from the lock service only.** The root tablet's own
descriptor row also has a server column, but it is ignored. Updating that row
means finding the root tablet, so if it were trusted, a stale value could never
be corrected: the lookup would keep chasing it. This was found by a test that
moves the root tablet.

**Where manifests live.** A tablet's SSTable list and redo point are stored in its
METADATA row, as in the paper, behind the `ManifestStore` interface Stage 2
introduced. The root tablet's own manifest cannot be stored in itself, so it is a
file in the shared file system. This is the one tablet that does not follow the
paper.

**Tablet server registration.** A server opens a lock service session, creates a
file named for itself in the servers directory (an ephemeral file, so it vanishes
with the session) and takes an exclusive lock on it (Section 5.2). The file holds
the server's address and its commit log directory, which is what another server
needs to recover its tablets. Before serving any request the server checks its
client-side lease, which ends before the lock service's own, and if the session is
lost it stops serving and drops its tablets.

**Assignment and migration.** Assigning a tablet is idempotent. Unassigning one
follows Section 6, speeding up tablet recovery: compact the memtable while still
serving, stop serving, compact again, so the next server needs no commit log. A
request that is already inside a tablet when it is unassigned must finish before
that second compaction, or it could be applied after it, acknowledged, and then
lost when the tablet closes, because the write would exist only in the old
server's log. Each tablet has a gate for this. A random stress test did not catch
removing the gate, since the window is nanoseconds wide, so
`TestUnassignWaitsForRequestsInsideTheTablet` holds a request inside the tablet
with a hook and checks that unassign waits.

**Clean shutdown has an order.** Flushing a tablet writes its manifest to METADATA,
and the METADATA tablets may be on the same server. A stopping server therefore
keeps serving while it drains: ordinary tablets first, then METADATA tablets, the
root last. A whole cluster flushes every server's ordinary tablets before any
server stops, because once a server holding a METADATA tablet is gone, the
others cannot record their manifests.

**What the client retries.** A failure that proves the request did not run (the
server does not serve that tablet) is always retried after relocating. A failure
that leaves it unknown whether the request ran (the connection dropped, the
attempt timed out) is retried only when repeating is harmless. Counter increments
are the exception: they are reported as `ErrMaybeApplied` rather than risk being
applied twice. Stage 5 adds request IDs so even those can be retried safely.

**Scans.** A scan streams rows from one tablet at a time and moves to the next
tablet at its boundary. Rows are delivered whole. If a server fails partway, the
scan resumes after the last row it delivered completely, so no row arrives twice
or in two pieces.

**Static assignment.** Until the master exists, `cluster` bootstraps METADATA,
creates tables and places tablets. It follows the same sequence the master will:
write a tablet's description to METADATA, ask a server to load it, then record
the server. The root tablet's rows are written straight to its server, because
nothing can locate the root until its location is published.

**Limits.** A tablet moved after a server crash is not recovered from the dead
server's commit log; that is Stage 4. Tablets are assigned by the harness, not
detected and reassigned. Tablet splits are Stage 3c. Table schemas are read from
the lock service once and cached.

## Master, recovery and splits (`internal/master`, `tablet`, `tabletserver`; Sections 5.2, 5.3, 6)

**A redo point for every commit log.** A commit log sequence number belongs to the
log it came from. The first version of the manifest held a single number, so a
tablet that moved from server A to B skipped the records in B's own log that were
numbered at or below A's. If B crashed before its first flush, acknowledged writes
were lost. The manifest now lists every log that may hold unflushed data for the
tablet, each with its own redo point, as the paper's METADATA rows do. Opening a
tablet replays all of them, other servers' logs first, and records this server's
log in the manifest before serving, so that if this server dies the next owner
knows where to look. That is also how recovery from a dead server works: the new
owner replays the dead server's log from the recorded point.

A tablet with no entry for this server's log has no data in it: whatever it holds
for the table's name predates the tablet being here (a table that was deleted and
created again, say). Its redo point starts at the end of the log, settled before
anything is replayed. And a replayed log cannot bring back data that a major
compaction dropped, because the redo point moves past it when the data is flushed.

**The master keeps no durable state.** When one takes over it rebuilds its view
from three sources (Section 5.2): the servers directory in the lock service, which
says who is alive; each live server, which says what it is serving; and METADATA,
which says what tablets exist. It also bootstraps a cluster that has none. At most
one master is active, by holding the master lock; standbys wait for it. Every
assignment carries the lock's fencing token and a tablet server checks it against
the lock service, so a master that was paused and replaced is refused.

**Order of assignment.** The root tablet comes first, since nothing in METADATA can
be read without it and its location is in the lock service. Then the other
METADATA tablets, then ordinary ones, because loading a tablet reads its manifest
from METADATA. The master queries servers for what they serve only after
bootstrapping; doing it before made it assign the root tablet a second time.

**A live server is trusted to hold what it was given.** During a split or a move a
server is briefly not serving a tablet it is about to. If the master reassigned a
tablet the moment a server failed to report it, the tablet would be on two servers
and one's writes would be lost; with that behavior, 121 to 192 of 480 acknowledged
writes disappeared in the split test on every run. The master now takes a tablet
back only when its server's registration is gone (the session expired, which a
server notices first, since its own lease check ends before the lock service's),
or after the server has failed to report it for MissingLimit checks in a row.
METADATA's recorded server is matched by address, so a server that restarted under
the same name, listening elsewhere, is not mistaken for the one that held it.

**Splits.** A tablet server splits a tablet when its own SSTables pass a size, at
the median row of its block index. A tablet's start row is implied by the end of
the tablet before it, so a split is committed by writing one new METADATA row, the
left child's. The existing row now describes the right child. No second write is
needed to keep the two consistent, and no state exists in which they overlap. If
the server dies right after that write, before loading either half, the master
finds both in METADATA and assigns them (`TestCrashRightAfterASplitCommit`).

The parent stops serving only while its last memtable is flushed and the row is
written; requests that arrive are told "wrong tablet" and relocate. The children
share the parent's SSTables, which are immutable, until each rewrites its own with
a major compaction. Compaction therefore stays within the tablet's own rows. Each
tablet's directory is keyed by its whole row range, so the parent's files are never
mistaken for a child's own and a fresh child is not split again before it has
written anything. The recorded start row of the existing row can be too small until
it is tidied, so the client library takes a tablet's start from the end of the
tablet before it whenever one lookup returns several rows.

**Scans must not be silently clamped.** A client's cache can say one tablet covers
`[a, c)` after it has split into `[a, b)` and `[b, c)`. The server serving `a` used
to clamp the scan to its half and return a normal complete result, so the client
moved on and skipped `[b, c)`. It showed up as a flake, about one run in four. A
scan request now must lie within the tablet it reaches, otherwise the server
answers "wrong tablet" and the client relocates. Only METADATA lookups, which
deliberately read as far as a tablet goes, ask for clamping.

**Garbage collection** is a mark and sweep (Section 6, exploiting immutability).
Mark: every SSTable listed in any METADATA row, plus the root tablet's manifest
file. Sweep: delete files in the tablet directories that nothing references and
that are older than the start of the mark phase by a grace period. A compaction
writes its output and only then records it, and a sweep between the two would
delete a file about to become live; files that new are never touched.
`TestGarbageCollectionRespectsTheGracePeriod` fails if the grace period is ignored.

**Load balancing** counts tablets and moves one at a time from the busiest server to
the idlest through the graceful unassign path, only when there is nothing
unassigned. It is deliberately simple; the paper does not describe its algorithm
either.

**Limits.** Recovery from a dead server replays that server's whole commit log,
filtered to the tablet, one tablet at a time. Stage 4 replaces it with the sorted,
segmented path of Section 6. Commit logs are never deleted. A manifest's list of
logs only grows. METADATA tablets other than the root are assigned and recovered
but not split. A split briefly blocks writes to the tablet.

## Recovery (`commitlog`, `master`, `cmd/bigtable`; Section 6)

**Why the log is sorted.** A server keeps one commit log for all its tablets, so a
tablet's mutations are mixed with every other tablet's. When the server dies its
tablets go to different servers, each of which needs only its own mutations. If
each read the whole log, it would be read once per tablet. So the master divides
the dead server's log into its segments and has the surviving servers sort them in
parallel by (table, row, sequence number), spreading the segments round-robin so
the work is shared the same way every time. A recovering tablet then finds its
mutations contiguous.

**An index makes that useful.** Each sorted segment has an index file with one entry
per frame: where it is and the first and last (table, row) in it. A tablet reads
only the frames that can hold its rows. In a test with 20,000 records in one large
segment, a 10-row range touched 2 of 79 frames. Records are then merged across the
log's segments by (table, row, sequence), which also drops the duplicate that a
writer switch can leave in two segments. The index is written last and renamed into
place, so a sorted segment that has one is complete. A marker file lists the
segments that have been sorted, and a log is read through its sorted copies only if
the marker covers every segment that exists. If sorting fails or an index is
damaged, the tablet reads the whole log, which is slower and still correct.

**Sort only what is needed.** A log is sorted only if some tablet that lists it has
a redo point below the log's last sequence number. A server that stopped cleanly
flushed everything, so nothing is sorted and no recovery is recorded.

**Where the time goes.** The master keeps a record of every recovery: when it
noticed the server was gone, how long the sort took, how long the tablet took to
open and how much of that was replay, and how many records it replayed. The
tablet reports how it came up in its assignment reply. Stage 7's recovery
breakdown comes from these.

**Retention.** A record is needed until every tablet whose manifest lists its log has
flushed past it, so the lowest redo point among those tablets says how much of a
log is dead weight. A live server is asked to delete its closed segments below that
point, using a record of each closed segment's highest sequence number; the segments
being written are never touched. A dead server's log is deleted whole once every
tablet has flushed past all of it, and not before. Tablets forget a log from their
manifest at their next flush once it is gone, so the list does not grow for ever.
Deleting a log early is the worst failure here, since it silently loses
acknowledged data; the trimming test deletes all segments if the redo point is
ignored and loses 80 of 300 rows.

**Real processes.** `cmd/bigtable` runs the lock service, the master or a tablet
server as its own process, each printing a line with its address when it is
serving. The end-to-end tests build it and run a cluster of real processes with
writers going, then `kill -9` a tablet server. In five runs the dead server's
tablet took writes again 1.0 to 1.45 seconds after the kill, with a 1 second lease,
so most of that is the time to notice. Killing the server that holds the root tablet
recovers in about the same time. Each run checks that every write acknowledged
before the kill (around 7,000) is present afterwards.

**Limits.** The master sorts a dead server's log before assigning its tablets, so
assignment waits for the sort; the paper overlaps them. The lock service in the
process tests is a single node, which loses its state if it stops. Recovery reads a
dead server's log through the shared directory, which stands in for GFS.

## Breaking it (`faults`, `linearize`, `chaos`; request IDs in `tablet`)

**What is checked.** The paper promises single-row atomicity: reads and writes of
one row behave as if each happened at one instant between its call and its
return. `internal/linearize` checks that with Porcupine over the operations the
clients recorded (`client.History`). Rows are independent, so each row is checked
on its own. The model covers one column: its state is the latest value or nothing,
`Set` replaces it, `Increment` adds to it, deletes clear it, and a read must see
the state. A write that failed with its outcome open (a timeout, a lost response,
the client giving up) may have taken effect at any moment after it was called, or
not at all; a write refused before anything was written, and a failed read, are
left out. A read that returns a cell of another row is a violation by itself.

**Request IDs.** A history with retried blind writes is not linearizable: a value
can reappear after another client overwrote it. So every mutation carries an ID
and the tablet records it in a reserved column family, in the same commit-log
record as the write. A retry finds the record under the row lock and returns the
original commit timestamp. Because the record is part of the row it survives
replay, flushes, compactions, splits and moves with no machinery of its own.
Records older than a window (ten minutes by default) are collected by the
family's policy. A row delete does not cover them. Increments can now be retried
like any other write; `NoDedup` turns the IDs off and brings back the paper's
rule that the client does not retry what it cannot prove safe.

**Faults.** `internal/faults` takes a seed. It wraps the file system (a write cut
short at a chosen byte, a bit flipped in a read, a slow sync) and puts
interceptors on client connections (a request dropped before it is sent, a
response dropped after the server acted on it, a delayed answer). Every
decision comes from the seed and is logged. The harness takes the wrappers as
options, so the same tests run with and without them.

**The nemesis.** A run (`internal/chaos`) starts four tablet servers, two masters
and a three-node Raft lock service, creates a table small enough to split and
flush within seconds, and runs six clients against nine hot rows (six registers,
three counters). While they run a nemesis, driven by the seed, kills tablet
servers and masters, partitions one member of the Raft group for a second or two,
and turns network and disk faults on and off for a second or so at a time. A
supervisor plays the cluster manager: a server or master that has died or lost
its session is replaced, since neither rejoins. When the nemesis stops, faults are
switched off, every row is read back, and the history is checked. A run fails if
the history is not linearizable, a row cannot be read for a minute, or a scan
reports that a source broke its contract.

**Results.** After the fixes in `BUGS.md`, 100 consecutive seeds (1.1 million
operations, run with the race detector) found no violation. Before them, about
one seed in ten failed, and the first runs found the bugs listed there. The seed
fixes the nemesis's schedule and each client's operations; the interleaving is
the scheduler's, so a failing seed is a starting point, not a replay.

**What it does not cover.** The checker sees one column of a row, not multi-column
atomicity. Scans are not checked. Faults are injected on the client's connections,
the shared file system and the Raft group; the master's and tablet servers' own
connections to each other are not wrapped. The cluster is one process, so a
"killed" server is one that stopped without flushing or telling the lock
service, not one that lost its memory.

## Enhancements (`lockservice`, `tablet`, `sstable`; Sections 4, 5.4, 6)

Three measured comparisons. Every number below came from one 4-core virtual
machine with a local SSD, one run each, so read them for their ratios and not
their absolute values. The harnesses are in the repository and print these tables.

### Lock service: single node against Raft

`go test ./internal/lockservice -run xxx -bench Compare -benchtime 2s -cpu 1`
runs Put, Get and KeepAlive against three deployments: the single-node store,
three replicas in one process with an in-memory transport and log, and three
replicas over loopback TCP with the Raft log in BoltDB, so each commit waits for
an fsync. `p1` is one caller; `p16` is 16 callers per CPU (64 goroutines).
Cost per operation, so lower is better; at `p16` the figure is wall time divided
by operations, that is, the inverse of throughput.

| deployment | op | p1 | p16 |
|---|---|---|---|
| single node | put | 0.66 µs | 0.59 µs |
| single node | get | 0.21 µs | 0.19 µs |
| single node | keep-alive | 0.13 µs | 0.14 µs |
| 3 replicas, in-memory | put | 58.8 µs | 23.6 µs |
| 3 replicas, in-memory | get | 18.6 µs | 16.6 µs |
| 3 replicas, in-memory | keep-alive | 44.0 µs | 20.8 µs |
| 3 replicas, TCP, BoltDB | put | 1,302 µs | 260 µs |
| 3 replicas, TCP, BoltDB | get | 17.8 µs | 11.3 µs |
| 3 replicas, TCP, BoltDB | keep-alive | 1,346 µs | 267 µs |

What follows from it. A replicated write costs one fsync round: about 1.3 ms
alone, about 0.26 ms per operation when callers overlap, because Raft batches
concurrent proposals into one log write. A read costs about 18 µs in every
replicated deployment, since it confirms leadership with a quorum before
answering and writes nothing. Keep-alives cost the same as writes, which is the
price of the divergence recorded earlier (keep-alives are log entries here;
Chubby serves them from the master's memory). With the default 3 second lease
and a keep-alive every second, a cluster of 1,000 servers adds about 1,000
log writes per second, within what 64 overlapping callers reach (about 3,800 per
second here), but it would be the first cost to remove: letting the leader
extend leases in memory and write only grants and expiries would take it out of
the log, at the price of a lease the next leader has to re-grant in full after
an election, which the takeover entry already does.

### Compaction strategies

`PaperPolicy` is Section 5.4: flush when the memtable fills, merge the newest
few SSTables when too many pile up. Two policies were added behind the same
interface: `SizeTieredPolicy`, which merges runs of neighbouring SSTables whose
sizes are within a ratio of each other, and `FlushOnlyPolicy`, which never
merges and serves as the bound. To allow a merge of SSTables that are not the
newest, `MergingCompaction` now leaves the memtable out when its run does not
start at the newest SSTable (it used to refuse). Reads and deletions behave the
same (`TestPoliciesPreserveWhatWasWritten` runs a model of 4,000 writes,
overwrites and row deletes under each).

The workload: 240,000 single-cell writes of 100-byte values to 40,000 keys
chosen uniformly (so each key is overwritten about six times), a 256 KB
memtable, 4 KB blocks, then 20,000 random point reads.
`COMPARE_COMPACTION=1 go test ./internal/tablet -run CompareCompactionPolicies -v`.

| policy | SSTables at end (max during) | write amplification | blocks read per get | disk / live data |
|---|---|---|---|---|
| flush only | 217 (216) | 1.19 | 8.29 | 7.11 |
| paper: merge newest 4 above 8 | 6 (9) | 12.97 | 1.22 | 1.36 |
| paper: merge newest 2 above 2 | 2 (3) | 36.78 | 1.07 | 1.23 |
| size-tiered: 4 of similar size | 8 (11) | 3.72 | 3.19 | 3.65 |
| size-tiered: 8 of similar size | 6 (16) | 2.75 | 3.22 | 3.71 |

Write amplification is bytes written to SSTables by every compaction divided by
bytes handed to the tablet. The paper's policy always merges the newest
SSTables, and after the first merge those include the large merged one, so the
big table is rewritten again on every later merge. Size-tiered merging rewrites
a byte about once per tier: 3.5 to 4.7 times less writing for 2.6 times the
blocks read per get and 2.7 times the disk space, because overwritten versions
survive until their tier is merged. Block reads are below the SSTable count
because the Bloom filters rule out most tables. Neither is better in general;
a write-heavy tablet with cold reads would choose size-tiered, a read-heavy one
the paper's. The default stays the paper's.

### Block cache

`sstable.BlockCache` (Section 6, caching for read performance) keeps recently
read data blocks, split into 16 locked LRU shards, shared by every SSTable of a
server (`BlockCacheBytes`, `-block-cache-bytes`; off by default). A cache hit is
not counted as a block read. Cached blocks are shared, which is safe because the
tablet copies every value it returns. 100,000 rows in one SSTable, 200,000 reads
with a Zipf (s=1.2) key distribution:

| cache | file reads per get | hit rate | µs per get |
|---|---|---|---|
| none | 1.014 | - | 3.9 |
| 1 MB | 0.098 | 89.0% | 1.9 |
| 8 MB | 0.020 | 96.6% | 1.6 |
| 64 MB | 0.014 | 97.1% | 2.3 |

The file system's own page cache was warm in this run, so the time saved is the
cost of the read and checksum, not of the disk; on a cold disk the saving is
larger. The 64 MB figure is slower than 8 MB with the same hit rate, which this
run did not explain (noise at this scale, or the cost of a larger heap; one run).
A cache of this kind does not hold the blocks of an SSTable after a compaction
replaces it, other than until they age out.

## Benchmarks (`internal/bench`, `cmd/bench`; Section 7)

`make bench` starts a cluster in one process (three tablet servers, a master, a
three-replica Raft lock service over TCP with its log in BoltDB), loads a table of
50,000 rows with 1,000-byte values split into six tablets, and runs the workloads
below with 32 concurrent clients. Commits are fsynced. Every run writes a JSON
report with the machine, the configuration and the commit to `bench/`. Four
reports are kept: `results.json` (this configuration), `results-nosync.json` (the
commit log's fsync off), `results-cache.json` (a 64 MB block cache per server;
the table is 50 MB, so reads are served from memory) and `results-1server.json`.

The numbers below are from one run each on a 4-core 2.3 GHz Xeon virtual machine
with a local SSD. The load generator, the three servers, the master and the lock
service share those four cores and one Go process, so these are not the paper's
numbers and are not comparable to them: the paper's tablet servers had their own
machines and read GFS over a network. Read the ratios, not the absolute values, and
treat differences under about 15% as noise (the same workload varied by that much
between runs). With one process the number of servers does not scale throughput
(see the last table).

### Workloads of Section 7

Operations per second, with latency in milliseconds (p50, p99). Scan counts rows.

| workload | fsync on | p50, p99 | fsync off | 64 MB cache |
|---|---|---|---|---|
| sequential write | 22,177 | 1.15, 5.6 | 56,400 | 20,401 |
| random write | 19,865 | 1.33, 6.6 | 40,039 | 22,093 |
| sequential read | 32,407 | 0.57, 4.5 | 38,786 | 67,576 |
| random read | 32,288 | 0.63, 4.4 | 33,306 | 69,984 |
| scan | 634,057 | 76 per 1,560 rows | 693,932 | 802,270 |

Writes cost one fsync per group of concurrent commits, and fsync is the whole
difference between the two write columns (2.5x for sequential, 2.0x for random).
Reads are not affected by it. The cache doubles read throughput and halves p50,
on a table small enough to fit. Random and sequential reads cost about the same because each is an independent
point read; nothing carries over from one to the next except what the operating
system or the block cache holds. Scans do not pay a round trip per row.

### YCSB

Workloads over 50,000 rows with Zipfian key choice (exponent 1.01, the smallest
Go's generator accepts; YCSB's is 0.99), one 1 KB cell per row, each run on a freshly
loaded table for 10 seconds. A is 50% reads and 50% updates, B is 95% reads, F is 50%
reads and 50% read-modify-write, which is a read followed by `MutateIf` on the
timestamp read, retried with randomized backoff when another writer got there
first. Latency in milliseconds, p50 / p99 / p99.9.

| workload | operations/s | read | update or read-modify-write |
|---|---|---|---|
| A | 11,755 | 1.4 / 8.5 / 11.2 | 2.7 / 10.9 / 15.2 |
| B | 18,961 | 1.1 / 6.0 / 8.1 | 1.6 / 15.9 / 29.4 |
| F | 4,616 | 1.7 / 9.3 / 13.9 | 6.3 / 142 / 331 |
| A, 64 MB cache | 25,733 | 0.6 / 2.5 / 5.9 | 1.5 / 7.9 / 12.2 |
| B, 64 MB cache | 44,538 | 0.65 / 2.3 / 5.1 | 0.9 / 5.1 / 7.6 |
| F, 64 MB cache | 11,364 | 0.6 / 2.5 / 5.8 | 1.9 / 85 / 224 |

Workload F is slow for the reason the hot key makes it slow: about a tenth of the
requests go to one row, so a read-modify-write often loses the race (12,783 lost
races among about 23,000 read-modify-writes, and 35,874 among about 57,000 with the
cache, where operations are faster and collide more) and the tail is a run of
retries. The
check-and-write itself is atomic in the tablet (`MutateIf`), so the counter
tests in `internal/cluster` get an exact total from eight writers contending for
one cell; only the throughput of a contended row is limited. This benchmark found
bug 9 in `docs/BUGS.md`, which cost 20x on this workload before it was fixed.

### Recovery

Three servers, 256 MB memtables (so the loaded data is still in the commit log),
kill one server with `Crash`, and read a row from each of its tablets until every
read succeeds. Times are milliseconds from the crash.

| rows loaded | tablets lost | master notices | sort | assign | replay | all readable | records replayed |
|---|---|---|---|---|---|---|---|
| 20,000 | 3 | 2,913 | 34 | 31 | 30 | 3,068 | 6,666 |
| 80,000 | 3 | 2,366 | 166 | 82 | 81 | 2,827 | 40,001 |

Recovery is dominated by noticing the failure. The master acts when the dead
server's three-second lease runs out, which took 2.4 to 2.9 seconds from the crash
(the last keep-alive came before it). Once it acts, sorting the dead server's log,
assigning the tablets and replaying their records takes under a quarter of a second
for 40,000 records. Sort, assign and replay are each the longest over the lost
tablets, and assign includes the replay.

### One server against three

| workload | 1 server | 3 servers |
|---|---|---|
| sequential write | 25,060 | 22,177 |
| random write | 20,167 | 19,865 |
| sequential read | 27,468 | 32,407 |
| random read | 25,761 | 32,288 |
| scan (rows/s) | 514,420 | 634,057 |

Three servers on four shared cores do not scale, which is expected: the extra
servers add processes, not CPUs. The paper's scaling figure (Section 7) needs
separate machines, which this repository does not have; no claim about scaling
is made.
