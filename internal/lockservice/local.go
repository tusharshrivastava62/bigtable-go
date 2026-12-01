package lockservice

import (
	"context"
	"sync"
	"time"
)

// LocalStore is the lock service without replication: the same state machine,
// applied under a mutex in one process. It is a baseline for measuring what
// Raft costs on metadata writes, and a convenient service for tests of the
// components above it. A LocalStore that crashes loses everything.
type LocalStore struct {
	*service
	e *localEngine
}

type LocalOptions struct {
	Clock Clock
	// ExpireInterval is how often leases are checked. Default 50ms.
	ExpireInterval time.Duration
}

type localEngine struct {
	mu    sync.Mutex
	st    *state
	h     *hub
	index uint64
	clock Clock
	stop  chan struct{}
	wg    sync.WaitGroup
	once  sync.Once
}

// NewLocalStore starts a single-node lock service.
func NewLocalStore(opts LocalOptions) *LocalStore {
	if opts.Clock == nil {
		opts.Clock = newMonoClock()
	}
	if opts.ExpireInterval <= 0 {
		opts.ExpireInterval = 50 * time.Millisecond
	}
	e := &localEngine{st: newState(), h: newHub(), clock: opts.Clock, stop: make(chan struct{})}
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		t := time.NewTicker(opts.ExpireInterval)
		defer t.Stop()
		for {
			select {
			case <-e.stop:
				return
			case <-t.C:
				expireDue(context.Background(), e, e.st, e.clock.Now().UnixNano())
			}
		}
	}()
	return &LocalStore{service: &service{eng: e}, e: e}
}

func (e *localEngine) propose(ctx context.Context, c Command) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	select {
	case <-e.stop:
		return Result{}, ErrClosed
	default:
	}
	e.index++
	c.Now = e.clock.Now().UnixNano()
	res, ev := e.st.apply(c, e.index)
	e.h.publish(ev)
	return res, nil
}

func (e *localEngine) read(ctx context.Context) (*state, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return e.st, nil
}

func (e *localEngine) watch(ctx context.Context, path string) (<-chan Event, error) {
	return e.h.add(ctx, path), nil
}

// Close stops the lease checker and ends all watches.
func (s *LocalStore) Close() error {
	s.e.once.Do(func() {
		close(s.e.stop)
		s.e.wg.Wait()
		s.e.h.closeAll()
	})
	return nil
}
