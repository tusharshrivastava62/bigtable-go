// Package lockservice is a small Chubby-shaped coordination service
// (Section 4). Bigtable uses Chubby for four jobs: ensuring there is at most
// one active master, discovering tablet servers and finalizing their deaths,
// storing the bootstrap location of the root tablet, and storing schema
// information and access control lists. This package offers what those jobs
// need and nothing else:
//
//   - sessions, held by clients through periodic keep-alives, whose expiry
//     releases everything the session owns
//   - exclusive locks, each carrying a fencing token
//   - small files, optionally ephemeral (deleted when their session ends)
//   - watches that deliver changes to files, directories and locks
//
// Two implementations share one state machine. RaftNode replicates it with
// Raft (hashicorp/raft); this is the divergence from the paper, which runs
// Chubby as a separate five-replica Paxos service. LocalStore applies the same
// commands without replication, as a baseline for measuring what consensus
// costs.
package lockservice

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

var (
	// ErrNotLeader is returned by a Raft node that is not the leader. The
	// concrete error is a *NotLeaderError carrying the leader's address.
	ErrNotLeader = errors.New("lockservice: not the leader")
	// ErrSessionExpired is returned for an operation on a session that no
	// longer exists, whether it expired or was closed.
	ErrSessionExpired = errors.New("lockservice: session expired")
	// ErrVersionMismatch is returned when a conditional write's version check
	// fails, or MustNotExist finds the file.
	ErrVersionMismatch = errors.New("lockservice: version mismatch")
	// ErrFenced is returned when a fencing check fails: the lock is no longer
	// held with the given token.
	ErrFenced = errors.New("lockservice: fencing token is stale")
	// ErrNotFound is returned for a missing file.
	ErrNotFound = errors.New("lockservice: not found")
	// ErrNotHolder is returned when a session unlocks a lock it does not hold.
	ErrNotHolder = errors.New("lockservice: session does not hold the lock")
	// ErrInvalidPath is returned for malformed paths.
	ErrInvalidPath = errors.New("lockservice: invalid path")
	// ErrTooLarge is returned for files over MaxFileSize.
	ErrTooLarge = errors.New("lockservice: file too large")
	// ErrClosed is returned after Close.
	ErrClosed = errors.New("lockservice: closed")
	// ErrUnavailable is returned when a replica cannot be reached.
	ErrUnavailable = errors.New("lockservice: unavailable")
)

// NotLeaderError reports which node is the leader, if the node knows.
type NotLeaderError struct{ Leader string }

func (e *NotLeaderError) Error() string {
	if e.Leader == "" {
		return "lockservice: not the leader (no leader known)"
	}
	return "lockservice: not the leader (leader is " + e.Leader + ")"
}

func (e *NotLeaderError) Is(target error) bool { return target == ErrNotLeader }

// MaxFileSize bounds a file. Chubby files are small by design.
const MaxFileSize = 256 << 10

// File is a small file in the namespace.
type File struct {
	Path string
	Data []byte
	// Version starts at 1 and increases on every write.
	Version uint64
	// Owner is the session that owns an ephemeral file, or zero.
	Owner uint64
	// ModIndex is the Raft log index of the last write.
	ModIndex uint64
}

// Fence conditions a write on a lock still being held with a given token. A
// client that lost its lock, say a master that was paused past its lease, is
// refused even though it has not noticed.
type Fence struct {
	Path  string
	Token uint64
}

// PutOptions conditions and shapes a Put.
type PutOptions struct {
	// Ephemeral makes the file disappear when Session ends.
	Ephemeral bool
	Session   uint64
	// MustNotExist makes the Put a create.
	MustNotExist bool
	// IfVersion, if non-zero, requires the file's current version to match.
	IfVersion uint64
	Fence     *Fence
}

// DeleteOptions conditions a Delete.
type DeleteOptions struct {
	IfVersion uint64
	Fence     *Fence
}

// LockResult is the outcome of TryLock.
type LockResult struct {
	Acquired bool
	// Token is the fencing token: the log index at which the lock was
	// acquired. Tokens only increase, so a later holder always has a larger
	// one than an earlier holder.
	Token uint64
	// Holder is the session that holds the lock, which is the caller when
	// Acquired.
	Holder uint64
}

// EventType classifies a watch event.
type EventType int

const (
	EventPut EventType = iota + 1
	EventDelete
	EventLockAcquired
	EventLockReleased
	// EventResync tells a watcher it may have missed events and should read
	// the state it cares about again.
	EventResync
)

func (t EventType) String() string {
	switch t {
	case EventPut:
		return "put"
	case EventDelete:
		return "delete"
	case EventLockAcquired:
		return "lock-acquired"
	case EventLockReleased:
		return "lock-released"
	case EventResync:
		return "resync"
	}
	return fmt.Sprintf("event(%d)", int(t))
}

// Event is a change delivered to a watcher.
type Event struct {
	Type    EventType
	Path    string
	Version uint64 // for puts
	Token   uint64 // for locks
	Index   uint64 // log index of the change
}

// Store is the lock service API. All operations are linearizable.
type Store interface {
	// OpenSession starts a session with the given lease. The session lives as
	// long as keep-alives arrive within ttl of each other.
	OpenSession(ctx context.Context, ttl time.Duration) (id uint64, err error)
	KeepAlive(ctx context.Context, session uint64) error
	// CloseSession ends a session at once, releasing its locks and deleting
	// its ephemeral files.
	CloseSession(ctx context.Context, session uint64) error

	Put(ctx context.Context, path string, data []byte, opts PutOptions) (version uint64, err error)
	Get(ctx context.Context, path string) (File, error)
	Delete(ctx context.Context, path string, opts DeleteOptions) error
	// List returns the names of the direct children of dir.
	List(ctx context.Context, dir string) ([]string, error)

	// TryLock acquires the exclusive lock at path for session, or reports who
	// holds it. Acquiring a lock the session already holds succeeds with the
	// same token.
	TryLock(ctx context.Context, path string, session uint64) (LockResult, error)
	Unlock(ctx context.Context, path string, session uint64) error
	// CheckLock returns ErrFenced unless the lock at path is held with token.
	CheckLock(ctx context.Context, path string, token uint64) error

	// Watch delivers events for path and everything beneath it. The channel is
	// closed when ctx ends or the watch can no longer be served; a consumer
	// that sees an EventResync or a closed channel should read the state it
	// cares about again.
	Watch(ctx context.Context, path string) (<-chan Event, error)

	Close() error
}

func validatePath(p string) error {
	if p == "/" {
		return nil
	}
	if !strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/") || strings.Contains(p, "//") || strings.ContainsRune(p, 0) {
		return fmt.Errorf("%w: %q", ErrInvalidPath, p)
	}
	for _, part := range strings.Split(p[1:], "/") {
		if part == "." || part == ".." {
			return fmt.Errorf("%w: %q", ErrInvalidPath, p)
		}
	}
	return nil
}

// under reports whether path is dir or lies beneath it.
func under(dir, path string) bool {
	if dir == "/" || dir == path {
		return true
	}
	return strings.HasPrefix(path, dir+"/")
}
