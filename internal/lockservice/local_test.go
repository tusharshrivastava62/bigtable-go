package lockservice

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

func eventually(t testing.TB, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, what)
}

func bg() context.Context { return context.Background() }

func newLocal(t testing.TB) *LocalStore {
	s := NewLocalStore(LocalOptions{ExpireInterval: 10 * time.Millisecond})
	t.Cleanup(func() { s.Close() })
	return s
}

func TestLocalFiles(t *testing.T) {
	s := newLocal(t)
	if _, err := s.Get(bg(), "/missing"); !errors.Is(err, ErrNotFound) {
		t.Errorf("Get of a missing file: %v", err)
	}
	v, err := s.Put(bg(), "/bigtable/root", []byte("tablet-server-3:7000"), PutOptions{})
	if err != nil || v != 1 {
		t.Fatalf("Put = %d, %v", v, err)
	}
	f, err := s.Get(bg(), "/bigtable/root")
	if err != nil || string(f.Data) != "tablet-server-3:7000" || f.Version != 1 {
		t.Fatalf("Get = %+v, %v", f, err)
	}
	f.Data[0] = 'X' // the caller's copy must not alias the store
	if g, _ := s.Get(bg(), "/bigtable/root"); g.Data[0] != 't' {
		t.Error("Get returned the store's own buffer")
	}
	if _, err := s.Put(bg(), "/bigtable/root", nil, PutOptions{MustNotExist: true}); !errors.Is(err, ErrVersionMismatch) {
		t.Errorf("create over existing: %v", err)
	}
	if _, err := s.Put(bg(), "/bigtable/root", []byte("v2"), PutOptions{IfVersion: 1}); err != nil {
		t.Errorf("compare-and-set: %v", err)
	}
	if _, err := s.Put(bg(), "/bigtable/root", []byte("v3"), PutOptions{IfVersion: 1}); !errors.Is(err, ErrVersionMismatch) {
		t.Errorf("stale compare-and-set: %v", err)
	}
	names, _ := s.List(bg(), "/bigtable")
	if fmt.Sprint(names) != "[root]" {
		t.Errorf("List = %v", names)
	}
	if err := s.Delete(bg(), "/bigtable/root", DeleteOptions{}); err != nil {
		t.Error(err)
	}
	if err := s.Delete(bg(), "/bigtable/root", DeleteOptions{}); !errors.Is(err, ErrNotFound) {
		t.Errorf("second delete: %v", err)
	}
}

func TestLocalRejectsBadInput(t *testing.T) {
	s := newLocal(t)
	if _, err := s.Put(bg(), "relative", nil, PutOptions{}); !errors.Is(err, ErrInvalidPath) {
		t.Errorf("relative path: %v", err)
	}
	if _, err := s.Put(bg(), "/big", make([]byte, MaxFileSize+1), PutOptions{}); !errors.Is(err, ErrTooLarge) {
		t.Errorf("oversized file: %v", err)
	}
	if _, err := s.Put(bg(), "/big", make([]byte, MaxFileSize), PutOptions{}); err != nil {
		t.Errorf("file at the limit: %v", err)
	}
	if _, err := s.Get(bg(), "/a/../b"); !errors.Is(err, ErrInvalidPath) {
		t.Errorf("dotdot: %v", err)
	}
}

func TestLocalSessionExpiryFreesLocksAndFiles(t *testing.T) {
	s := newLocal(t)
	dead, _ := s.OpenSession(bg(), 100*time.Millisecond) // never renewed
	live, _ := s.OpenSession(bg(), time.Hour)
	if r, _ := s.TryLock(bg(), "/master", dead); !r.Acquired {
		t.Fatal("dead session could not lock")
	}
	s.Put(bg(), "/servers/dead", []byte("addr"), PutOptions{Ephemeral: true, Session: dead})
	s.Put(bg(), "/servers/live", []byte("addr"), PutOptions{Ephemeral: true, Session: live})

	events, _ := s.Watch(bg(), "/")
	eventually(t, 3*time.Second, "the dead session's lock to free", func() bool {
		r, _ := s.TryLock(bg(), "/master", live)
		return r.Acquired
	})
	if _, err := s.Get(bg(), "/servers/dead"); !errors.Is(err, ErrNotFound) {
		t.Errorf("ephemeral file of an expired session: %v", err)
	}
	if _, err := s.Get(bg(), "/servers/live"); err != nil {
		t.Errorf("a live session's file: %v", err)
	}
	if err := s.KeepAlive(bg(), dead); !errors.Is(err, ErrSessionExpired) {
		t.Errorf("keep-alive after expiry: %v", err)
	}
	// The watcher saw the file disappear.
	deadline := time.After(time.Second)
	for sawDelete := false; !sawDelete; {
		select {
		case ev := <-events:
			sawDelete = ev.Type == EventDelete && ev.Path == "/servers/dead"
		case <-deadline:
			t.Fatal("no delete event for the expired session's file")
		}
	}
}

func TestLocalKeepAliveKeepsSessionAlive(t *testing.T) {
	s := newLocal(t)
	id, _ := s.OpenSession(bg(), 150*time.Millisecond)
	s.TryLock(bg(), "/l", id)
	for i := 0; i < 12; i++ { // 600ms, four lease periods
		time.Sleep(50 * time.Millisecond)
		if err := s.KeepAlive(bg(), id); err != nil {
			t.Fatalf("keep-alive %d: %v", i, err)
		}
	}
	if err := s.CheckLock(bg(), "/l", 2); err != nil && !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	if r, _ := s.TryLock(bg(), "/l", id); !r.Acquired {
		t.Error("renewed session lost its lock")
	}
}

func TestWatchDeliversMatchingEventsInOrder(t *testing.T) {
	s := newLocal(t)
	ctx, cancel := context.WithCancel(bg())
	defer cancel()
	events, err := s.Watch(ctx, "/servers")
	if err != nil {
		t.Fatal(err)
	}
	s.Put(bg(), "/servers/a", []byte("1"), PutOptions{})
	s.Put(bg(), "/serversX/ignored", []byte("1"), PutOptions{}) // shares a string prefix only
	s.Put(bg(), "/elsewhere", []byte("1"), PutOptions{})
	s.Put(bg(), "/servers/b", []byte("1"), PutOptions{})
	s.Delete(bg(), "/servers/a", DeleteOptions{})
	want := []struct {
		typ  EventType
		path string
	}{{EventPut, "/servers/a"}, {EventPut, "/servers/b"}, {EventDelete, "/servers/a"}}
	var lastIndex uint64
	for _, w := range want {
		select {
		case ev := <-events:
			if ev.Type != w.typ || ev.Path != w.path {
				t.Fatalf("event = %v %s, want %v %s", ev.Type, ev.Path, w.typ, w.path)
			}
			if ev.Index <= lastIndex {
				t.Errorf("event indexes must increase: %d after %d", ev.Index, lastIndex)
			}
			lastIndex = ev.Index
		case <-time.After(time.Second):
			t.Fatalf("missing event %v %s", w.typ, w.path)
		}
	}
	select {
	case ev := <-events:
		t.Errorf("unexpected event %+v", ev)
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	eventually(t, time.Second, "the watch channel to close", func() bool {
		select {
		case _, ok := <-events:
			return !ok
		default:
			return false
		}
	})
}

func TestWatchLockEvents(t *testing.T) {
	s := newLocal(t)
	id, _ := s.OpenSession(bg(), time.Hour)
	events, _ := s.Watch(bg(), "/master")
	s.TryLock(bg(), "/master", id)
	s.Unlock(bg(), "/master", id)
	got := []EventType{(<-events).Type, (<-events).Type}
	if got[0] != EventLockAcquired || got[1] != EventLockReleased {
		t.Errorf("lock events = %v", got)
	}
}

// A watcher that does not keep up is cut off rather than allowed to stall the
// service; closing its channel tells it to read the state again.
func TestSlowWatcherIsClosed(t *testing.T) {
	s := newLocal(t)
	events, _ := s.Watch(bg(), "/w")
	for i := 0; i < watchBuffer+50; i++ {
		s.Put(bg(), "/w/x", []byte("v"), PutOptions{})
	}
	n := 0
	deadline := time.After(2 * time.Second)
	for {
		select {
		case _, ok := <-events:
			if !ok {
				if n > watchBuffer {
					t.Errorf("received %d events from a full buffer of %d", n, watchBuffer)
				}
				return
			}
			n++
		case <-deadline:
			t.Fatal("the lagging watcher was never closed")
		}
	}
}

func TestClosedStoreRefusesWork(t *testing.T) {
	s := NewLocalStore(LocalOptions{})
	events, _ := s.Watch(bg(), "/")
	s.Close()
	if _, err := s.Put(bg(), "/x", nil, PutOptions{}); !errors.Is(err, ErrClosed) {
		t.Errorf("Put after Close: %v", err)
	}
	if _, ok := <-events; ok {
		t.Error("watch should end at Close")
	}
	if err := s.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
}

// ---- the client-side session -------------------------------------------------

func TestSessionStaysValidWhileRenewing(t *testing.T) {
	s := newLocal(t)
	sess, err := OpenSession(bg(), s, 200*time.Millisecond, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close(bg())
	lock, _, err := sess.TryLock(bg(), "/master")
	if err != nil || lock == nil {
		t.Fatalf("TryLock: %v %v", lock, err)
	}
	time.Sleep(900 * time.Millisecond) // more than four leases
	if !sess.Valid() {
		t.Fatal("session lost despite renewals")
	}
	if err := s.CheckLock(bg(), "/master", lock.Token); err != nil {
		t.Errorf("lock lost: %v", err)
	}
}

func TestSessionCloseReleasesEverything(t *testing.T) {
	s := newLocal(t)
	sess, _ := OpenSession(bg(), s, time.Hour, nil)
	lock, _, _ := sess.TryLock(bg(), "/master")
	sess.PutEphemeral(bg(), "/servers/me", []byte("addr"))
	if err := sess.Close(bg()); err != nil {
		t.Fatal(err)
	}
	if sess.Valid() {
		t.Error("closed session is still valid")
	}
	select {
	case <-sess.Expired():
	default:
		t.Error("Expired should be closed after Close")
	}
	if err := s.CheckLock(bg(), "/master", lock.Token); !errors.Is(err, ErrFenced) {
		t.Errorf("lock survived Close: %v", err)
	}
	if _, err := s.Get(bg(), "/servers/me"); !errors.Is(err, ErrNotFound) {
		t.Errorf("ephemeral file survived Close: %v", err)
	}
	if err := sess.Close(bg()); err != nil {
		t.Errorf("second Close: %v", err)
	}
}

type flakyStore struct {
	Store
	failKeepAlive atomic.Bool
}

func (f *flakyStore) KeepAlive(ctx context.Context, id uint64) error {
	if f.failKeepAlive.Load() {
		return &NotLeaderError{}
	}
	return f.Store.KeepAlive(ctx, id)
}

// When renewals stop getting through, the client must give up on the session
// before the server can hand its locks to someone else.
func TestClientExpiresBeforeServer(t *testing.T) {
	local := newLocal(t)
	flaky := &flakyStore{Store: local}
	sess, err := OpenSession(bg(), flaky, 400*time.Millisecond, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close(bg())
	if l, _, _ := sess.TryLock(bg(), "/master"); l == nil {
		t.Fatal("no lock")
	}
	time.Sleep(250 * time.Millisecond) // let a renewal or two succeed
	flaky.failKeepAlive.Store(true)

	rival, _ := local.OpenSession(bg(), time.Hour)
	var rivalGotLock time.Time
	gaveUp := make(chan time.Time, 1)
	go func() {
		<-sess.Expired()
		gaveUp <- time.Now()
	}()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if r, _ := local.TryLock(bg(), "/master", rival); r.Acquired {
			rivalGotLock = time.Now()
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if rivalGotLock.IsZero() {
		t.Fatal("the server never expired the session")
	}
	select {
	case clientGaveUp := <-gaveUp:
		if !clientGaveUp.Before(rivalGotLock) {
			t.Errorf("client gave up at %v, rival got the lock at %v: the client must stop first", clientGaveUp, rivalGotLock)
		}
	case <-time.After(time.Second):
		t.Error("client never gave up its session")
	}
	if sess.Valid() {
		t.Error("Valid must be false once the lease is lost")
	}
}

func TestSessionLearnsOfServerSideExpiry(t *testing.T) {
	s := newLocal(t)
	sess, _ := OpenSession(bg(), s, 400*time.Millisecond, nil)
	defer sess.Close(bg())
	s.CloseSession(bg(), sess.ID()) // someone else ends it
	select {
	case <-sess.Expired(): // the next keep-alive finds the session gone
	case <-time.After(3 * time.Second):
		t.Fatal("session never noticed")
	}
}

func TestAcquireWaitTakesOverFromAHolder(t *testing.T) {
	s := newLocal(t)
	active, _ := OpenSession(bg(), s, time.Hour, nil)
	standby, _ := OpenSession(bg(), s, time.Hour, nil)
	defer standby.Close(bg())
	first, _, _ := active.TryLock(bg(), "/master")

	got := make(chan *Lock, 1)
	go func() {
		l, err := standby.AcquireWait(bg(), "/master")
		if err != nil {
			t.Error(err)
		}
		got <- l
	}()
	select {
	case <-got:
		t.Fatal("standby took a lock that was held")
	case <-time.After(150 * time.Millisecond):
	}
	active.Close(bg()) // the active master's session ends
	select {
	case l := <-got:
		if l == nil || l.Token <= first.Token {
			t.Errorf("standby's token %v must exceed the old master's %d", l, first.Token)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("standby never took over")
	}
}

func TestAcquireWaitStopsWhenSessionIsLost(t *testing.T) {
	s := newLocal(t)
	holder, _ := s.OpenSession(bg(), time.Hour)
	s.TryLock(bg(), "/master", holder)
	waiter, _ := OpenSession(bg(), s, 400*time.Millisecond, nil)
	errc := make(chan error, 1)
	go func() { _, err := waiter.AcquireWait(bg(), "/master"); errc <- err }()
	time.Sleep(50 * time.Millisecond)
	s.CloseSession(bg(), waiter.ID())
	select {
	case err := <-errc:
		if err == nil {
			t.Error("AcquireWait should fail once its session is gone")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("AcquireWait never returned")
	}
}

func TestLockFencePutThroughSession(t *testing.T) {
	s := newLocal(t)
	a, _ := OpenSession(bg(), s, time.Hour, nil)
	lockA, _, _ := a.TryLock(bg(), "/master")
	if _, err := s.Put(bg(), "/root", []byte("a"), PutOptions{Fence: lockA.Fence()}); err != nil {
		t.Fatalf("fenced put by the holder: %v", err)
	}
	lockA.Release(bg())
	b, _ := OpenSession(bg(), s, time.Hour, nil)
	lockB, _, _ := b.TryLock(bg(), "/master")
	if _, err := s.Put(bg(), "/root", []byte("zombie"), PutOptions{Fence: lockA.Fence()}); !errors.Is(err, ErrFenced) {
		t.Errorf("the old master's write must be refused: %v", err)
	}
	if err := s.Delete(bg(), "/root", DeleteOptions{Fence: lockA.Fence()}); !errors.Is(err, ErrFenced) {
		t.Errorf("the old master's delete must be refused: %v", err)
	}
	if _, err := s.Put(bg(), "/root", []byte("b"), PutOptions{Fence: lockB.Fence()}); err != nil {
		t.Errorf("the new master's write: %v", err)
	}
	if f, _ := s.Get(bg(), "/root"); !bytes.Equal(f.Data, []byte("b")) {
		t.Errorf("file = %q", f.Data)
	}
}
