package lockservice

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Session is a client's handle on a lock service session. It renews the lease in
// the background and tells the client the moment it can no longer rely on it.
//
// The client's view of the lease is deliberately shorter than the server's. A
// renewal that was sent at time t is considered good until t + 0.9*ttl, and the
// server, which stamps the renewal after it arrives, holds the session at least
// until t + ttl. So whenever the server could expire the session, the client has
// already declared it lost. A tablet server checks Valid before serving, and a
// master before acting, so neither keeps working after another process could
// have taken over (Section 4: a tablet server stops serving its tablets if it
// loses its exclusive lock).
type Session struct {
	store Store
	id    uint64
	ttl   time.Duration
	clock Clock

	mu       sync.Mutex
	leaseEnd time.Time
	closed   bool

	expired chan struct{}
	once    sync.Once
	stop    chan struct{}
	wg      sync.WaitGroup
}

// OpenSession opens a session and starts renewing it.
func OpenSession(ctx context.Context, store Store, ttl time.Duration, clock Clock) (*Session, error) {
	if clock == nil {
		clock = newMonoClock()
	}
	start := clock.Now()
	id, err := store.OpenSession(ctx, ttl)
	if err != nil {
		return nil, err
	}
	s := &Session{
		store: store, id: id, ttl: ttl, clock: clock,
		leaseEnd: start.Add(ttl * 9 / 10),
		expired:  make(chan struct{}), stop: make(chan struct{}),
	}
	s.wg.Add(1)
	go s.keepAliveLoop()
	return s, nil
}

// ID returns the session ID used with Store calls.
func (s *Session) ID() uint64 { return s.id }

// Expired is closed when the session is lost: the server dropped it, or the
// client could not renew it in time.
func (s *Session) Expired() <-chan struct{} { return s.expired }

// Valid reports whether the client may still act on the session's locks.
func (s *Session) Valid() bool {
	select {
	case <-s.expired:
		return false
	default:
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.closed && s.clock.Now().Before(s.leaseEnd)
}

func (s *Session) lose() { s.once.Do(func() { close(s.expired) }) }

func (s *Session) keepAliveLoop() {
	defer s.wg.Done()
	interval := s.ttl / 4
	for {
		select {
		case <-s.stop:
			return
		case <-time.After(interval):
		}
		sent := s.clock.Now()
		ctx, cancel := context.WithTimeout(context.Background(), s.ttl/2)
		err := s.store.KeepAlive(ctx, s.id)
		cancel()
		switch {
		case err == nil:
			s.mu.Lock()
			s.leaseEnd = sent.Add(s.ttl * 9 / 10)
			s.mu.Unlock()
			interval = s.ttl / 4
		case errors.Is(err, ErrSessionExpired):
			s.lose()
			return
		default:
			// A transient failure: keep trying, faster, until the lease runs out.
			interval = s.ttl / 20
			s.mu.Lock()
			end := s.leaseEnd
			s.mu.Unlock()
			if !s.clock.Now().Before(end) {
				s.lose()
				return
			}
		}
	}
}

// Close ends the session, releasing its locks and deleting its ephemeral
// files.
func (s *Session) Close(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()
	close(s.stop)
	s.wg.Wait()
	err := s.store.CloseSession(ctx, s.id)
	s.lose()
	if errors.Is(err, ErrSessionExpired) {
		return nil
	}
	return err
}

// Abandon stops renewing the session without telling the server, as a crashed
// process would. The server expires it when the lease runs out. For tests and
// fault injection.
func (s *Session) Abandon() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.mu.Unlock()
	close(s.stop)
	s.wg.Wait()
	s.lose()
}

// PutEphemeral writes a file that disappears with the session.
func (s *Session) PutEphemeral(ctx context.Context, path string, data []byte) (uint64, error) {
	return s.store.Put(ctx, path, data, PutOptions{Ephemeral: true, Session: s.id})
}

// Lock is a held lock together with its fencing token.
type Lock struct {
	Path    string
	Token   uint64
	session *Session
}

// Fence returns the condition to attach to writes that this lock protects.
func (l *Lock) Fence() *Fence { return &Fence{Path: l.Path, Token: l.Token} }

// Release gives the lock up.
func (l *Lock) Release(ctx context.Context) error {
	return l.session.store.Unlock(ctx, l.Path, l.session.id)
}

// TryLock tries once. If someone else holds the lock it returns nil and that
// holder's session.
func (s *Session) TryLock(ctx context.Context, path string) (*Lock, uint64, error) {
	r, err := s.store.TryLock(ctx, path, s.id)
	if err != nil {
		return nil, 0, err
	}
	if !r.Acquired {
		return nil, r.Holder, nil
	}
	return &Lock{Path: path, Token: r.Token, session: s}, s.id, nil
}

// AcquireWait blocks until it holds the lock, watching for the current holder
// to let go. This is how standby masters wait for the active master's lock
// (Section 4: at most one active master at any time).
func (s *Session) AcquireWait(ctx context.Context, path string) (*Lock, error) {
	for {
		wctx, cancel := context.WithCancel(ctx)
		events, err := s.store.Watch(wctx, path)
		if err != nil && !retryable(err) {
			cancel()
			return nil, err
		}
		l, _, err := s.TryLock(ctx, path)
		if err == nil && l != nil {
			cancel()
			return l, nil
		}
		if err != nil && !retryable(err) {
			cancel()
			return nil, err
		}
		// Wake on a release, a resync or a closed watch; poll as a backstop.
		select {
		case <-ctx.Done():
			cancel()
			return nil, ctx.Err()
		case <-s.expired:
			cancel()
			return nil, ErrSessionExpired
		case <-events:
		case <-time.After(250 * time.Millisecond):
		}
		cancel()
	}
}
