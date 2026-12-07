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
