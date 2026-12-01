package lockservice

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"testing"
	"time"
)

const sec = int64(time.Second)

// stateHarness applies commands with an increasing log index, like Raft does.
type stateHarness struct {
	t   *testing.T
	st  *state
	idx uint64
}

func newHarness(t *testing.T) *stateHarness { return &stateHarness{t: t, st: newState()} }

func (h *stateHarness) apply(c Command) (Result, []Event) {
	h.idx++
	return h.st.apply(c, h.idx)
}

func (h *stateHarness) open(now, ttl int64) uint64 {
	r, _ := h.apply(Command{Type: CmdOpenSession, Now: now, TTL: ttl})
	return r.Session
}

func TestSessionLeaseAndExpiry(t *testing.T) {
	h := newHarness(t)
	s := h.open(0, 10*sec) // deadline 10s
	if r, _ := h.apply(Command{Type: CmdExpireSession, Session: s, Now: 5 * sec}); r.Code != codeNotDue {
		t.Errorf("expiry before the deadline: %+v", r)
	}
	h.apply(Command{Type: CmdKeepAlive, Session: s, Now: 8 * sec}) // deadline 18s
	if r, _ := h.apply(Command{Type: CmdExpireSession, Session: s, Now: 12 * sec}); r.Code != codeNotDue {
		t.Errorf("expiry after renewal: %+v", r)
	}
	if r, _ := h.apply(Command{Type: CmdExpireSession, Session: s, Now: 18 * sec}); r.Code != codeOK {
		t.Errorf("expiry at the deadline: %+v", r)
	}
	if r, _ := h.apply(Command{Type: CmdKeepAlive, Session: s, Now: 19 * sec}); r.Code != codeNoSession {
		t.Errorf("keep-alive on an expired session: %+v", r)
	}
}

// The order commands reach the log decides the outcome, identically on every
// replica. A renewal committed before an expiry wins; after it, it loses.
func TestKeepAliveAndExpireRaceIsDecidedByLogOrder(t *testing.T) {
	a := newHarness(t)
	sa := a.open(0, 10*sec)
	a.apply(Command{Type: CmdKeepAlive, Session: sa, Now: 9 * sec})
	if r, _ := a.apply(Command{Type: CmdExpireSession, Session: sa, Now: 10 * sec}); r.Code != codeNotDue {
		t.Errorf("renewal committed first must save the session: %+v", r)
	}

	b := newHarness(t)
	sb := b.open(0, 10*sec)
	if r, _ := b.apply(Command{Type: CmdExpireSession, Session: sb, Now: 10 * sec}); r.Code != codeOK {
		t.Errorf("expiry committed first must win: %+v", r)
	}
	if r, _ := b.apply(Command{Type: CmdKeepAlive, Session: sb, Now: 9 * sec}); r.Code != codeNoSession {
		t.Errorf("late renewal must be refused: %+v", r)
	}
}

func TestLogicalClockNeverGoesBackward(t *testing.T) {
	h := newHarness(t)
	s := h.open(100*sec, 10*sec)
	// A new leader whose clock is behind stamps commands with older times.
	h.apply(Command{Type: CmdKeepAlive, Session: s, Now: 50 * sec})
	if h.st.logicalClock() != 100*sec {
		t.Errorf("clock went back to %d", h.st.logicalClock())
	}
	if r, _ := h.apply(Command{Type: CmdExpireSession, Session: s, Now: 60 * sec}); r.Code != codeNotDue {
		t.Errorf("a stale timestamp must not expire a session early: %+v", r)
	}
}

func TestTakeoverExtendsLeases(t *testing.T) {
	h := newHarness(t)
	s := h.open(0, 10*sec)
	// The old leader dies at t=9s; the new one takes over at t=14s.
	h.apply(Command{Type: CmdTakeover, Now: 14 * sec})
	if r, _ := h.apply(Command{Type: CmdExpireSession, Session: s, Now: 20 * sec}); r.Code != codeNotDue {
		t.Errorf("the lease should run to 24s after takeover: %+v", r)
	}
	if r, _ := h.apply(Command{Type: CmdExpireSession, Session: s, Now: 24 * sec}); r.Code != codeOK {
		t.Errorf("but not beyond it: %+v", r)
	}
}

func TestLocksAndFencingTokens(t *testing.T) {
	h := newHarness(t)
	s1, s2 := h.open(0, 100*sec), h.open(0, 100*sec)
	r1, ev := h.apply(Command{Type: CmdTryLock, Path: "/master", Session: s1})
	if !r1.Acquired || r1.Token == 0 || len(ev) != 1 || ev[0].Type != EventLockAcquired {
		t.Fatalf("first acquire: %+v %v", r1, ev)
	}
	if r, ev := h.apply(Command{Type: CmdTryLock, Path: "/master", Session: s2}); r.Acquired || r.Holder != s1 || len(ev) != 0 {
		t.Errorf("contended acquire: %+v", r)
	}
	if r, _ := h.apply(Command{Type: CmdTryLock, Path: "/master", Session: s1}); !r.Acquired || r.Token != r1.Token {
		t.Errorf("re-acquire by the holder must keep the token: %+v", r)
	}
	if r, _ := h.apply(Command{Type: CmdUnlock, Path: "/master", Session: s2}); r.Code != codeNotHolder {
		t.Errorf("unlock by a non-holder: %+v", r)
	}
	h.apply(Command{Type: CmdUnlock, Path: "/master", Session: s1})
	r2, _ := h.apply(Command{Type: CmdTryLock, Path: "/master", Session: s2})
	if !r2.Acquired || r2.Token <= r1.Token {
		t.Fatalf("a later holder must get a larger token: %d then %d", r1.Token, r2.Token)
	}

	// The old holder's token no longer authorizes writes; the new one does.
	put := func(token uint64) Result {
		r, _ := h.apply(Command{Type: CmdPut, Path: "/root", Data: []byte("x"), FencePath: "/master", FenceToken: token})
		return r
	}
	if r := put(r1.Token); r.Code != codeFenced {
		t.Errorf("stale token: %+v", r)
	}
	if r := put(r2.Token); r.Code != codeOK {
		t.Errorf("current token: %+v", r)
	}
	if r, _ := h.apply(Command{Type: CmdDelete, Path: "/root", FencePath: "/master", FenceToken: r1.Token}); r.Code != codeFenced {
		t.Errorf("stale token on delete: %+v", r)
	}
	// A fence on a lock nobody holds fails too.
	if r, _ := h.apply(Command{Type: CmdPut, Path: "/p", FencePath: "/nobody", FenceToken: 1}); r.Code != codeFenced {
		t.Errorf("fence on a free lock: %+v", r)
	}
}

func TestLockRequiresLiveSession(t *testing.T) {
	h := newHarness(t)
	if r, _ := h.apply(Command{Type: CmdTryLock, Path: "/l", Session: 999}); r.Code != codeNoSession {
		t.Errorf("lock by an unknown session: %+v", r)
	}
	if r, _ := h.apply(Command{Type: CmdPut, Path: "/e", Ephemeral: true, Session: 999}); r.Code != codeNoSession {
		t.Errorf("ephemeral file for an unknown session: %+v", r)
	}
}

func TestSessionEndReleasesEverything(t *testing.T) {
	for _, how := range []string{"close", "expire"} {
		t.Run(how, func(t *testing.T) {
			h := newHarness(t)
			s := h.open(0, 10*sec)
			other := h.open(0, 100*sec)
			h.apply(Command{Type: CmdTryLock, Path: "/b/lock", Session: s})
			h.apply(Command{Type: CmdTryLock, Path: "/a/lock", Session: s})
			h.apply(Command{Type: CmdPut, Path: "/servers/s1", Data: []byte("addr"), Ephemeral: true, Session: s})
			h.apply(Command{Type: CmdPut, Path: "/keep", Data: []byte("durable"), Session: s}) // not ephemeral
			h.apply(Command{Type: CmdPut, Path: "/servers/s2", Data: []byte("addr"), Ephemeral: true, Session: other})

			var ev []Event
			if how == "close" {
				_, ev = h.apply(Command{Type: CmdCloseSession, Session: s, Now: sec})
			} else {
				_, ev = h.apply(Command{Type: CmdExpireSession, Session: s, Now: 10 * sec})
			}
			want := []Event{
				{Type: EventLockReleased, Path: "/a/lock"},
				{Type: EventLockReleased, Path: "/b/lock"},
				{Type: EventDelete, Path: "/servers/s1"},
			}
			if len(ev) != len(want) {
				t.Fatalf("events = %+v", ev)
			}
			for i, w := range want {
				if ev[i].Type != w.Type || ev[i].Path != w.Path {
					t.Errorf("event %d = %+v, want %+v (deterministic path order)", i, ev[i], w)
				}
			}
			if _, ok := h.st.get("/servers/s1"); ok {
				t.Error("ephemeral file survived its session")
			}
			if _, ok := h.st.get("/keep"); !ok {
				t.Error("a durable file must outlive its writer's session")
			}
			if _, ok := h.st.get("/servers/s2"); !ok {
				t.Error("another session's file was removed")
			}
			if _, held := h.st.lockToken("/a/lock"); held {
				t.Error("lock survived its session")
			}
		})
	}
}

func TestPutAndDeleteConditions(t *testing.T) {
	h := newHarness(t)
	put := func(data string, c Command) Result {
		c.Type, c.Path, c.Data = CmdPut, "/f", []byte(data)
		r, _ := h.apply(c)
		return r
	}
	if r := put("v1", Command{MustNotExist: true}); r.Code != codeOK || r.Version != 1 {
		t.Fatalf("create: %+v", r)
	}
	if r := put("again", Command{MustNotExist: true}); r.Code != codeVersion {
		t.Errorf("create over an existing file: %+v", r)
	}
	if r := put("v2", Command{IfVersion: 1}); r.Code != codeOK || r.Version != 2 {
		t.Errorf("update at the right version: %+v", r)
	}
	if r := put("v3", Command{IfVersion: 1}); r.Code != codeVersion {
		t.Errorf("update at a stale version: %+v", r)
	}
	if r := put("v3", Command{}); r.Version != 3 {
		t.Errorf("unconditional update: %+v", r)
	}
	if r, _ := h.apply(Command{Type: CmdDelete, Path: "/f", IfVersion: 2}); r.Code != codeVersion {
		t.Errorf("delete at a stale version: %+v", r)
	}
	if r, ev := h.apply(Command{Type: CmdDelete, Path: "/f", IfVersion: 3}); r.Code != codeOK || len(ev) != 1 || ev[0].Type != EventDelete {
		t.Errorf("delete: %+v %v", r, ev)
	}
	if r, _ := h.apply(Command{Type: CmdDelete, Path: "/f"}); r.Code != codeNotFound {
		t.Errorf("delete of a missing file: %+v", r)
	}
	// A conditional update of a file that does not exist fails.
	if r := put("x", Command{IfVersion: 1}); r.Code != codeVersion {
		t.Errorf("update of a missing file at version 1: %+v", r)
	}
	// Versions restart at 1 after a delete.
	if r := put("fresh", Command{}); r.Version != 1 {
		t.Errorf("recreated file version = %d", r.Version)
	}
}

func TestListDirectories(t *testing.T) {
	h := newHarness(t)
	for _, p := range []string{"/bigtable/servers/a", "/bigtable/servers/b", "/bigtable/servers/b/extra", "/bigtable/master", "/other", "/bigtable-x/y"} {
		h.apply(Command{Type: CmdPut, Path: p, Data: []byte("x")})
	}
	cases := map[string][]string{
		"/":                   {"bigtable", "bigtable-x", "other"},
		"/bigtable":           {"master", "servers"},
		"/bigtable/servers":   {"a", "b"},
		"/bigtable/servers/b": {"extra"},
		"/nothing":            {},
	}
	for dir, want := range cases {
		got := h.st.list(dir)
		if len(got) == 0 && len(want) == 0 {
			continue
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("list(%s) = %v, want %v", dir, got, want)
		}
	}
}

func TestPathValidation(t *testing.T) {
	for _, p := range []string{"", "a", "/a/", "/a//b", "/a/../b", "/a/./b", "/a\x00b"} {
		if validatePath(p) == nil {
			t.Errorf("%q should be invalid", p)
		}
	}
	for _, p := range []string{"/", "/a", "/a/b/c"} {
		if err := validatePath(p); err != nil {
			t.Errorf("%q: %v", p, err)
		}
	}
	if !under("/a", "/a/b") || !under("/a", "/a") || under("/a", "/ab") || !under("/", "/x") {
		t.Error("under() boundary")
	}
}

// ---- replicas must agree ------------------------------------------------------

func randomCommand(r *rand.Rand, now *int64, sessions []uint64) Command {
	*now += int64(r.Intn(5)-1) * sec / 2 // time mostly advances, sometimes steps back
	c := Command{Now: *now}
	sess := func() uint64 {
		if len(sessions) == 0 || r.Intn(8) == 0 {
			return uint64(r.Intn(50)) // possibly nonexistent
		}
		return sessions[r.Intn(len(sessions))]
	}
	paths := []string{"/a", "/a/b", "/a/c", "/d", "/servers/x", "/servers/y"}
	path := paths[r.Intn(len(paths))]
	switch r.Intn(16) {
	case 0, 1:
		c.Type, c.TTL = CmdOpenSession, int64(1+r.Intn(8))*sec
	case 2:
		c.Type, c.Session = CmdKeepAlive, sess()
	case 3:
		c.Type, c.Session = CmdCloseSession, sess()
	case 4:
		c.Type, c.Session = CmdExpireSession, sess()
	case 5:
		c.Type, c.Path, c.Data = CmdPut, path, []byte{byte(r.Intn(256))}
		c.MustNotExist = r.Intn(4) == 0
		c.IfVersion = uint64(r.Intn(3))
		if r.Intn(3) == 0 {
			c.Ephemeral, c.Session = true, sess()
		}
		if r.Intn(5) == 0 {
			c.FencePath, c.FenceToken = "/lock", uint64(r.Intn(40))
		}
	case 6:
		c.Type, c.Path, c.IfVersion = CmdDelete, path, uint64(r.Intn(3))
	case 7, 8:
		c.Type, c.Path, c.Session = CmdTryLock, "/lock", sess()
	case 9, 10, 11:
		c.Type, c.Path, c.Session = CmdUnlock, "/lock", sess()
	case 12, 13, 14:
		c.Type, c.Session = CmdExpireSession, sess()
	default:
		c.Type = CmdTakeover
	}
	return c
}

// Two replicas applying the same log must end in the same state and return the
// same results, and a replica restored from a snapshot partway through must
// catch up to the same state. This is what makes it safe to replicate the state
// machine with Raft.
func TestReplicasAgree(t *testing.T) {
	for seed := int64(1); seed <= 20; seed++ {
		r := rand.New(rand.NewSource(seed))
		a, b := newState(), newState()
		var restored *state
		var now int64
		var sessions []uint64
		for i := uint64(1); i <= 600; i++ {
			c := randomCommand(r, &now, sessions)
			ra, ea := a.apply(c, i)
			rb, eb := b.apply(c, i)
			if !reflect.DeepEqual(ra, rb) || !reflect.DeepEqual(ea, eb) {
				t.Fatalf("seed %d, command %d (%+v): replicas diverged\n %+v %v\n %+v %v", seed, i, c, ra, ea, rb, eb)
			}
			if restored != nil {
				rr, er := restored.apply(c, i)
				if !reflect.DeepEqual(ra, rr) || !reflect.DeepEqual(ea, er) {
					t.Fatalf("seed %d, command %d: snapshot-restored replica diverged", seed, i)
				}
			}
			if c.Type == CmdOpenSession {
				sessions = append(sessions, ra.Session)
			}
			if i == 300 {
				snap, err := a.snapshot()
				if err != nil {
					t.Fatal(err)
				}
				restored = newState()
				if err := restored.restore(snap); err != nil {
					t.Fatal(err)
				}
			}
		}
		sa, _ := a.snapshot()
		sb, _ := b.snapshot()
		sr, _ := restored.snapshot()
		if !bytes.Equal(sa, sb) || !bytes.Equal(sa, sr) {
			t.Fatalf("seed %d: final states differ", seed)
		}
	}
}

func TestRestoreRejectsGarbage(t *testing.T) {
	if err := newState().restore([]byte("not json")); err == nil {
		t.Error("garbage snapshot accepted")
	}
	s := newState()
	if err := s.restore([]byte("{}")); err != nil || s.sessions == nil || s.files == nil || s.locks == nil {
		t.Errorf("an empty snapshot must give usable maps: %v", err)
	}
}

func TestResultErrors(t *testing.T) {
	cases := map[resultCode]error{
		codeNoSession: ErrSessionExpired, codeVersion: ErrVersionMismatch, codeFenced: ErrFenced,
		codeNotFound: ErrNotFound, codeNotHolder: ErrNotHolder,
	}
	for code, want := range cases {
		if err := resultErr(Result{Code: code}); !errors.Is(err, want) {
			t.Errorf("%s -> %v, want %v", code, err, want)
		}
	}
	if resultErr(Result{}) != nil {
		t.Error("success is not an error")
	}
	var e error = &NotLeaderError{Leader: "x"}
	if !errors.Is(e, ErrNotLeader) || fmt.Sprint(e) == "" {
		t.Error("NotLeaderError must match ErrNotLeader")
	}
}
