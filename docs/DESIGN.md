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
