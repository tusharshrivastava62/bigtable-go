# bigtable-go

A Go implementation of Bigtable as described in Chang et al., *Bigtable: A
Distributed Storage System for Structured Data*, OSDI 2006: the data model,
SSTables and the memtable, tablets served by a fleet of tablet servers, the
three-level location hierarchy, a master that assigns tablets and recovers dead
servers from their commit logs, and a lock service for election and liveness.

It is tested by breaking it: a fault injector for files and connections, a
recorded client history checked for linearizability, and seeded chaos runs. The
bugs those found are written up in [docs/BUGS.md](docs/BUGS.md). Design decisions,
one per component, are in [docs/DESIGN.md](docs/DESIGN.md).

## Architecture

```
                +--------------------------------------+
                |  client library (internal/client)    |
                |  location cache, retries, request    |
                |  IDs, streaming scans                |
                +-------+----------------------+-------+
                        | locate tablet        | read / mutate / scan
                        v                      v
   +-----------------------------+   +-------------------------------------+
   | METADATA table              |   | tablet servers                      |
   |   root tablet               |   |   (internal/tabletserver)           |
   |   -> METADATA tablets       |   |   per tablet: memtable + SSTables   |
   |   -> user tablets           |   |   per server: one commit log        |
   +-----------------------------+   +------+--------------------+---------+
                                            |                    |
        +-----------------------+           | files              | lease, locks
        | master                |-----------+                    |
        | (internal/master)     |  assign, split, balance,       v
        |                       |  recover from sorted logs   +----------------+
        +-----------+-----------+                             | lock service   |
                    +---------- election, liveness ---------->| (internal/     |
                                                              |  lockservice)  |
   +-----------------------------------------------------------------------+
   | shared directory (internal/gfs): SSTables, commit logs, manifests     |
   +-----------------------------------------------------------------------+
```

A tablet server holds a lease in the lock service and serves the tablets the
master assigned to it. Writes go to the server's commit log (group commit, two
writers with failover) and then the tablet's memtable; when the memtable fills it
is written out as an SSTable. A read merges the memtable and the SSTables. When a
server's lease expires the master sorts its commit log in parallel, assigns its
tablets to other servers, and each replays only its own slice of the sorted log.

## Where the paper is in the code

| Paper | Package | Notes |
|---|---|---|
| 2 Data model: rows, columns, timestamps, GC | `internal/cell`, `internal/tablet` | byte-comparable keys; per-family version and age limits |
| 3 API: atomic row mutations, counters, scans | `internal/client`, `internal/tablet` | also `MutateIf`, a check-and-mutate on cell timestamps |
| 4 Chubby | `internal/lockservice` | Raft-based, see below |
| 4 GFS | `internal/gfs` | a shared directory |
| 4 SSTable | `internal/sstable` | 64 KB blocks, index, Bloom filter, CRC-32C per block, block cache |
| 5.1 Tablet location | `internal/metadata`, `internal/client` | root tablet, METADATA tablets, client cache with stale eviction |
| 5.2 Tablet assignment | `internal/master` | election, liveness, assignment, balancing, table create and delete |
| 5.3 Tablet serving | `internal/tablet`, `internal/tabletserver`, `internal/memtable`, `internal/commitlog` | skip-list memtable, redo points, splits |
| 5.4 Compactions | `internal/tablet` | minor, merging and major behind a `Policy` interface; size-tiered added |
| 6 Commit-log implementation | `internal/commitlog` | two writers, sorted and indexed segments for recovery |
| 6 Speeding up tablet recovery | `internal/master`, `internal/commitlog` | parallel sort by the surviving servers |
| 6 Caching for read performance | `internal/sstable` | block cache only |
| 6 Bloom filters | `internal/sstable` | row and column hashes |
| 7 Performance evaluation | `internal/bench`, `cmd/bench` | the workloads, plus YCSB A, B and F |

## The lock service

Bigtable depends on Chubby, a separate Paxos-replicated service. This repository
replaces it with a state machine embedded in the Bigtable processes and replicated
with [hashicorp/raft](https://github.com/hashicorp/raft). It offers what the paper
uses Chubby for: sessions with leases, locks with fencing tokens, small files,
ephemeral files and watches. A tablet server's registration is an ephemeral file
that it holds a lock on; the master election is a lock; the root tablet's location
and the table schemas are files. Fencing tokens let a tablet server refuse an
assignment from a master that has been replaced. The service runs as a single
node, in memory, or as a Raft group over TCP with the log in BoltDB. Keep-alives
are log entries, where Chubby answers them from memory; measured costs are in
[docs/DESIGN.md](docs/DESIGN.md).

## Building and running

Go 1.24 or later.

```bash
go build ./...
go test -race ./...
```

Start a whole cluster in one process and use it from a second terminal:

```bash
go run ./cmd/bigtable local -data /tmp/bt
# prints: ready local 127.0.0.1:PORT
```

```bash
LOCK=127.0.0.1:PORT
go run ./cmd/bigtable create-table -lock $LOCK -table users -family info:3 -family stats
go run ./cmd/bigtable set -lock $LOCK -table users -row alice -col info:email -value alice@example.org
go run ./cmd/bigtable get -lock $LOCK -table users -row alice
go run ./cmd/bigtable incr -lock $LOCK -table users -row alice -col stats:visits
go run ./cmd/bigtable scan -lock $LOCK -table users
```

The roles also run as separate processes: `bigtable lockservice`, `bigtable master`
and `bigtable tabletserver`, pointed at one lock service and one data directory.
The tests start real processes and `kill -9` them under load.

Fault injection and linearizability checks run with the race detector:

```bash
CHAOS_SEEDS=1,2,3 CHAOS_DURATION=8s go test -race ./internal/chaos
```

## Results

Measured by `make bench` on a 4-core 2.3 GHz Xeon virtual machine with a local SSD,
one run each. The load generator, three tablet servers, the master and a
three-replica Raft lock service share the four cores and one process, with the
commit log fsynced on every commit. These are not the paper's numbers and are not
comparable to them; read the ratios. The full tables, the latency percentiles and
the JSON reports are in [docs/DESIGN.md](docs/DESIGN.md) and [bench/](bench/).

| workload (50,000 rows of 1 KB, 32 clients) | operations per second |
|---|---|
| sequential write | 22,177 |
| random write | 19,865 |
| sequential read | 32,407 |
| random read | 32,288 |
| scan (rows) | 634,057 |
| YCSB A (50% read, 50% update) | 11,755 |
| YCSB B (95% read, 5% update) | 18,961 |
| YCSB F (50% read, 50% read-modify-write) | 4,616 |

Without fsync, writes run 2 to 2.5 times faster and reads are unchanged. With a
64 MB block cache per server, point reads run about twice as fast. After a tablet
server is killed, its tablets are readable again in 2.4 to 2.9 seconds, nearly all
of which is waiting for its three-second lease to expire; sorting its log,
assigning the tablets and replaying 40,000 records takes under a quarter of a
second. A write costs one fsync round in the lock service, 1.3 ms for one caller
and 0.26 ms per operation with 64 callers.

Write amplification under the paper's merging policy was 13 on an overwrite-heavy
workload, against 3.7 for size-tiered merging, which in turn read 2.6 times as many
blocks per get and used 2.7 times the disk.

## What testing found

Eight bugs came from fault injection and chaos runs, one from the benchmark:
a retried write applied twice, a damaged frame length mistaken for a torn tail
(which lost acknowledged writes), a commit log that lost both writers for good, a
memtable seek that returned a cell of another row, and others. Each entry in
[docs/BUGS.md](docs/BUGS.md) gives the fault, what happened and the fix. With the
fixes, 100 consecutive chaos seeds passed with no linearizability violation
(1.1 million operations); before them, about one seed in ten failed.

## Deviations from the paper

- **Shared directory instead of GFS.** Recovery works the same way, since any
  server can read any server's files, but there is no replication or chunk server.
- **Raft lock service instead of Chubby**, as above: one Raft group, keep-alives
  through the log, no multi-cell deployment.
- **Request IDs.** Every mutation carries one, recorded in the same commit-log record
  as the write, so a retried mutation applies once. The paper has no such mechanism.
  `client.Options.NoDedup` turns it off.
- **`MutateIf`**, an atomic check on cell timestamps followed by a mutation.
- **The root tablet's manifest** is a file in the shared directory; every other
  tablet's is a METADATA row, as in the paper.
- **One checksum per commit-log group-commit frame**, not per record.
- **The master balances by counting tablets**; the paper does not describe its
  algorithm. It sorts a dead server's log and then assigns its tablets, where the
  paper overlaps the two.
- **A tablet is briefly unavailable while it splits**: its last flush runs with
  writes blocked. METADATA tablets other than the root are assigned and recovered
  but not split. Tablets are not merged.
- **Not implemented:** compression, locality groups and the scan cache (each has a
  `TODO` comment at the place it would go, citing the paper section), multi-row
  transactions, server-side scripting, authentication and TLS.
- **Section 7 numbers** come from one machine, not a cluster, so the paper's
  scaling experiment is not reproduced.
