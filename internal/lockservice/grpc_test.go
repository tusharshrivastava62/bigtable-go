package lockservice

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
)

// serveGRPC puts a gRPC server in front of a store and returns its address.
func serveGRPC(t testing.TB, store Store) (addr string, stop func()) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	RegisterGRPC(srv, store)
	go srv.Serve(l)
	var once bool
	stop = func() {
		if !once {
			once = true
			srv.Stop()
		}
	}
	t.Cleanup(stop)
	return l.Addr().String(), stop
}

func remote(t testing.TB, addrs ...string) *FailoverStore {
	t.Helper()
	r, err := NewRemoteStore(addrs)
	if err != nil {
		t.Fatal(err)
	}
	r.AttemptTimeout = 500 * time.Millisecond
	t.Cleanup(func() { r.Close() })
	return r
}

func TestGRPCCarriesEveryOperation(t *testing.T) {
	addr, _ := serveGRPC(t, newLocal(t))
	s := remote(t, addr)
	ctx := ctxFor(t, 10*time.Second)

	id, err := s.OpenSession(ctx, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.KeepAlive(ctx, id); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, "/servers/a", []byte("addr-a"), PutOptions{Ephemeral: true, Session: id}); err != nil {
		t.Fatal(err)
	}
	f, err := s.Get(ctx, "/servers/a")
	if err != nil || string(f.Data) != "addr-a" || f.Version != 1 || f.Owner != id {
		t.Fatalf("Get = %+v, %v", f, err)
	}
	if names, err := s.List(ctx, "/servers"); err != nil || fmt.Sprint(names) != "[a]" {
		t.Errorf("List = %v, %v", names, err)
	}
	r, err := s.TryLock(ctx, "/master", id)
	if err != nil || !r.Acquired || r.Token == 0 {
		t.Fatalf("TryLock = %+v, %v", r, err)
	}
	if err := s.CheckLock(ctx, "/master", r.Token); err != nil {
		t.Errorf("CheckLock: %v", err)
	}
	if _, err := s.Put(ctx, "/root", []byte("x"), PutOptions{Fence: &Fence{Path: "/master", Token: r.Token}}); err != nil {
		t.Errorf("fenced put: %v", err)
	}
	if err := s.Unlock(ctx, "/master", id); err != nil {
		t.Error(err)
	}
	if err := s.Delete(ctx, "/root", DeleteOptions{}); err != nil {
		t.Error(err)
	}
	if err := s.CloseSession(ctx, id); err != nil {
		t.Error(err)
	}
	if _, err := s.Get(ctx, "/servers/a"); !errors.Is(err, ErrNotFound) {
		t.Errorf("ephemeral file after CloseSession: %v", err)
	}
}

// Every sentinel error must come out of the wire as the same sentinel.
func TestGRPCPreservesErrors(t *testing.T) {
	addr, _ := serveGRPC(t, newLocal(t))
	s := remote(t, addr)
	ctx := ctxFor(t, 10*time.Second)
	id, _ := s.OpenSession(ctx, time.Hour)
	lock, _ := s.TryLock(ctx, "/m", id)
	s.Put(ctx, "/f", []byte("v"), PutOptions{})

	cases := []struct {
		name string
		err  error
		want error
	}{
		{"not found", func() error { _, e := s.Get(ctx, "/nope"); return e }(), ErrNotFound},
		{"version", func() error { _, e := s.Put(ctx, "/f", nil, PutOptions{IfVersion: 9}); return e }(), ErrVersionMismatch},
		{"create over existing", func() error { _, e := s.Put(ctx, "/f", nil, PutOptions{MustNotExist: true}); return e }(), ErrVersionMismatch},
		{"fenced", func() error {
			_, e := s.Put(ctx, "/f", nil, PutOptions{Fence: &Fence{Path: "/m", Token: lock.Token + 1}})
			return e
		}(), ErrFenced},
		{"check lock", s.CheckLock(ctx, "/m", lock.Token+1), ErrFenced},
		{"expired session", s.KeepAlive(ctx, 9999), ErrSessionExpired},
		{"not holder", s.Unlock(ctx, "/m", 9999), ErrNotHolder},
		{"bad path", func() error { _, e := s.Get(ctx, "relative"); return e }(), ErrInvalidPath},
		{"too large", func() error { _, e := s.Put(ctx, "/big", make([]byte, MaxFileSize+1), PutOptions{}); return e }(), ErrTooLarge},
	}
	for _, c := range cases {
		if !errors.Is(c.err, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, c.err, c.want)
		}
	}
}

func TestGRPCWatch(t *testing.T) {
	addr, _ := serveGRPC(t, newLocal(t))
	s := remote(t, addr)
	ctx, cancel := context.WithCancel(bg())
	defer cancel()
	events, err := s.Watch(ctx, "/servers")
	if err != nil {
		t.Fatal(err)
	}
	// The watch is registered by the time Watch returns, so nothing below can
	// be missed.
	s.Put(bg(), "/servers/a", []byte("1"), PutOptions{})
	s.Put(bg(), "/other", []byte("1"), PutOptions{})
	s.Delete(bg(), "/servers/a", DeleteOptions{})
	for _, want := range []EventType{EventPut, EventDelete} {
		select {
		case ev := <-events:
			if ev.Type != want || ev.Path != "/servers/a" {
				t.Fatalf("event = %+v, want %v", ev, want)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("missing %v event", want)
		}
	}
	cancel()
	eventually(t, 3*time.Second, "the watch to close", func() bool {
		select {
		case _, ok := <-events:
			return !ok
		default:
			return false
		}
	})
}

func TestGRPCSessionHelperAndStandby(t *testing.T) {
	addr, _ := serveGRPC(t, newLocal(t))
	s := remote(t, addr)
	active, err := OpenSession(bg(), s, 400*time.Millisecond, nil)
	if err != nil {
		t.Fatal(err)
	}
	standby, _ := OpenSession(bg(), s, 400*time.Millisecond, nil)
	defer standby.Close(bg())
	first, _, _ := active.TryLock(bg(), "/master")
	got := make(chan *Lock, 1)
	go func() { l, _ := standby.AcquireWait(bg(), "/master"); got <- l }()
	time.Sleep(900 * time.Millisecond) // the active session keeps renewing meanwhile
	if !active.Valid() {
		t.Fatal("active session lost")
	}
	select {
	case <-got:
		t.Fatal("standby took a held lock")
	default:
	}
	active.Close(bg())
	select {
	case l := <-got:
		if l == nil || l.Token <= first.Token {
			t.Errorf("standby lock %+v", l)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("standby never took over")
	}
}

func TestGRPCFailsOverBetweenEndpoints(t *testing.T) {
	good, _ := serveGRPC(t, newLocal(t))
	dead, stopDead := serveGRPC(t, newLocal(t))
	stopDead()
	// The dead endpoint is listed first; the client must move on.
	s := remote(t, dead, good)
	if _, err := s.Put(ctxFor(t, 10*time.Second), "/k", []byte("v"), PutOptions{}); err != nil {
		t.Fatalf("Put with one dead endpoint: %v", err)
	}
	if f, err := s.Get(ctxFor(t, 10*time.Second), "/k"); err != nil || string(f.Data) != "v" {
		t.Errorf("Get: %+v %v", f, err)
	}
}

func TestGRPCRaftClusterFailover(t *testing.T) {
	c := newCluster(t, 3, ClusterOptions{})
	addrs := make([]string, 3)
	stops := make([]func(), 3)
	for i := 0; i < 3; i++ {
		addrs[i], stops[i] = serveGRPC(t, c.Node(i))
	}

	// A follower says who the leader is, in a form that survives the wire.
	leader := c.Leader()
	li := c.IndexOf(leader)
	fi := (li + 1) % 3
	follower := remote(t, addrs[fi])
	_, err := follower.Put(ctxFor(t, time.Second), "/x", nil, PutOptions{})
	var nl *NotLeaderError
	if !errors.Is(err, ErrNotLeader) || !errors.As(err, &nl) || nl.Leader != leader.Addr() {
		t.Errorf("follower via gRPC: %v, want NotLeaderError naming %s", err, leader.Addr())
	}

	// A client over all three endpoints finds the leader and survives losing it.
	s := remote(t, addrs...)
	if _, err := s.Put(ctxFor(t, 10*time.Second), "/k", []byte("v1"), PutOptions{}); err != nil {
		t.Fatal(err)
	}
	stops[li]()
	c.Stop(li)
	waitNewLeader(t, c, leader)
	f, err := s.Get(ctxFor(t, 10*time.Second), "/k")
	if err != nil || string(f.Data) != "v1" {
		t.Errorf("after losing the leader: %+v, %v", f, err)
	}
	if _, err := s.Put(ctxFor(t, 10*time.Second), "/k2", []byte("v2"), PutOptions{}); err != nil {
		t.Errorf("write after failover: %v", err)
	}
}

func TestGRPCWatchAcrossFailoverResyncs(t *testing.T) {
	c := newCluster(t, 3, ClusterOptions{})
	addrs := make([]string, 3)
	stops := make([]func(), 3)
	for i := 0; i < 3; i++ {
		addrs[i], stops[i] = serveGRPC(t, c.Node(i))
	}
	s := remote(t, addrs...)
	ctx, cancel := context.WithCancel(bg())
	defer cancel()
	events, err := s.Watch(ctx, "/w")
	if err != nil {
		t.Fatal(err)
	}
	old := c.Leader()
	stops[c.IndexOf(old)]()
	c.Stop(c.IndexOf(old))
	waitNewLeader(t, c, old)
	deadline := time.After(10 * time.Second)
	for resynced := false; !resynced; {
		select {
		case ev := <-events:
			resynced = ev.Type == EventResync
		case <-deadline:
			t.Fatal("no resync after the leader was lost")
		}
	}
	s.Put(ctxFor(t, 10*time.Second), "/w/new", []byte("1"), PutOptions{})
	for {
		select {
		case ev := <-events:
			if ev.Type == EventPut && ev.Path == "/w/new" {
				return
			}
		case <-deadline:
			t.Fatal("watch dead after reconnecting")
		}
	}
}
