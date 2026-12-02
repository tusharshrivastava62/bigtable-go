package lockservice

import (
	"context"
	"errors"
	"sync"
	"time"
)

// FailoverStore is a Store over several replicas of the lock service. It finds
// the leader, follows it across elections, and retries operations that fail
// because the replica it asked was not the leader. The tablet server, master and
// client library use it whether the replicas are in the same process
// (ClusterClient) or reached over gRPC (NewRemoteStore).
type FailoverStore struct {
	backends func() []Store
	// AttemptTimeout bounds each try against one replica, so a leader cut off
	// from its peers does not use up the caller's whole deadline.
	AttemptTimeout time.Duration

	mu     sync.Mutex
	hint   Store
	closer func() error
}

// ClusterClient is a FailoverStore over in-process Raft nodes.
type ClusterClient = FailoverStore

// NewFailoverStore returns a store over the replicas backends() reports.
func NewFailoverStore(backends func() []Store) *FailoverStore {
	return &FailoverStore{backends: backends, AttemptTimeout: time.Second}
}

// NewClusterClient returns a client over the nodes nodes() reports.
func NewClusterClient(nodes func() []*RaftNode) *ClusterClient {
	return NewFailoverStore(func() []Store {
		ns := nodes()
		out := make([]Store, len(ns))
		for i, n := range ns {
			out[i] = n
		}
		return out
	})
}

var _ Store = (*FailoverStore)(nil)

func (c *FailoverStore) order() []Store {
	all := c.backends()
	c.mu.Lock()
	hint := c.hint
	c.mu.Unlock()
	out := make([]Store, 0, len(all))
	if hint != nil {
		for _, n := range all {
			if n == hint {
				out = append(out, n)
			}
		}
	}
	for _, n := range all {
		if n != hint {
			out = append(out, n)
		}
	}
	return out
}

func retryable(err error) bool {
	return errors.Is(err, ErrNotLeader) || errors.Is(err, ErrClosed) ||
		errors.Is(err, ErrUnavailable) || errors.Is(err, context.DeadlineExceeded)
}

func callAs[T any](c *FailoverStore, ctx context.Context, fn func(ctx context.Context, s Store) (T, error)) (T, error) {
	var zero T
	var last error
	for attempt := 0; ; attempt++ {
		for _, n := range c.order() {
			actx, cancel := context.WithTimeout(ctx, c.AttemptTimeout)
			v, err := fn(actx, n)
			cancel()
			if err == nil || !retryable(err) {
				if err == nil || !errors.Is(err, ErrNotLeader) {
					c.mu.Lock()
					c.hint = n
					c.mu.Unlock()
				}
				return v, err
			}
			last = err
			if ctx.Err() != nil {
				return zero, ctx.Err()
			}
		}
		select {
		case <-ctx.Done():
			if last != nil {
				return zero, last
			}
			return zero, ctx.Err()
		case <-time.After(time.Duration(min(attempt+1, 10)) * 10 * time.Millisecond):
		}
	}
}

func callErr(c *FailoverStore, ctx context.Context, fn func(ctx context.Context, s Store) error) error {
	_, err := callAs(c, ctx, func(ctx context.Context, s Store) (struct{}, error) { return struct{}{}, fn(ctx, s) })
	return err
}

func (c *FailoverStore) OpenSession(ctx context.Context, ttl time.Duration) (uint64, error) {
	return callAs(c, ctx, func(ctx context.Context, s Store) (uint64, error) { return s.OpenSession(ctx, ttl) })
}

func (c *FailoverStore) KeepAlive(ctx context.Context, id uint64) error {
	return callErr(c, ctx, func(ctx context.Context, s Store) error { return s.KeepAlive(ctx, id) })
}

func (c *FailoverStore) CloseSession(ctx context.Context, id uint64) error {
	return callErr(c, ctx, func(ctx context.Context, s Store) error { return s.CloseSession(ctx, id) })
}

func (c *FailoverStore) Put(ctx context.Context, path string, data []byte, opts PutOptions) (uint64, error) {
	return callAs(c, ctx, func(ctx context.Context, s Store) (uint64, error) { return s.Put(ctx, path, data, opts) })
}

func (c *FailoverStore) Get(ctx context.Context, path string) (File, error) {
	return callAs(c, ctx, func(ctx context.Context, s Store) (File, error) { return s.Get(ctx, path) })
}

func (c *FailoverStore) Delete(ctx context.Context, path string, opts DeleteOptions) error {
	return callErr(c, ctx, func(ctx context.Context, s Store) error { return s.Delete(ctx, path, opts) })
}

func (c *FailoverStore) List(ctx context.Context, dir string) ([]string, error) {
	return callAs(c, ctx, func(ctx context.Context, s Store) ([]string, error) { return s.List(ctx, dir) })
}

func (c *FailoverStore) TryLock(ctx context.Context, path string, session uint64) (LockResult, error) {
	return callAs(c, ctx, func(ctx context.Context, s Store) (LockResult, error) { return s.TryLock(ctx, path, session) })
}

func (c *FailoverStore) Unlock(ctx context.Context, path string, session uint64) error {
	return callErr(c, ctx, func(ctx context.Context, s Store) error { return s.Unlock(ctx, path, session) })
}

func (c *FailoverStore) CheckLock(ctx context.Context, path string, token uint64) error {
	return callErr(c, ctx, func(ctx context.Context, s Store) error { return s.CheckLock(ctx, path, token) })
}

// Watch keeps a watch alive across leader changes. When it has to reconnect it
// sends an EventResync, because events between the old leader's last delivery
// and the new watch may have been missed.
func (c *FailoverStore) Watch(ctx context.Context, path string) (<-chan Event, error) {
	open := func() (<-chan Event, error) {
		return callAs(c, ctx, func(_ context.Context, s Store) (<-chan Event, error) {
			// The watch outlives the attempt, so it uses the caller's context.
			return s.Watch(ctx, path)
		})
	}
	src, err := open()
	if err != nil {
		return nil, err
	}
	out := make(chan Event, 256)
	go func() {
		defer close(out)
		for {
			for ev := range src {
				select {
				case out <- ev:
				case <-ctx.Done():
					return
				}
			}
			for {
				if ctx.Err() != nil {
					return
				}
				next, err := open()
				if err == nil {
					src = next
					break
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(20 * time.Millisecond):
				}
			}
			select {
			case out <- Event{Type: EventResync, Path: path}:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}

func (c *FailoverStore) Close() error {
	if c.closer != nil {
		return c.closer()
	}
	return nil
}
