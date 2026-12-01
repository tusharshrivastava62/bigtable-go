package lockservice

import (
	"encoding/json"
	"sort"
	"strings"
	"sync"
)

// The state machine. It is deterministic: applying the same commands in the
// same order gives the same state on every replica. In particular it never
// reads a clock. Every command carries a timestamp stamped by whichever node
// proposed it, and the machine keeps a logical clock that is the maximum
// timestamp it has seen. A session's lease runs to that logical clock plus its
// TTL when it is opened or renewed. Expiry is itself a command, valid only if
// the logical clock has reached the deadline when it is applied, so a
// keep-alive that was committed first always beats an expiry proposed later.

// CmdType names a command.
type CmdType string

const (
	CmdOpenSession   CmdType = "open"
	CmdKeepAlive     CmdType = "keepalive"
	CmdCloseSession  CmdType = "close"
	CmdExpireSession CmdType = "expire"
	CmdPut           CmdType = "put"
	CmdDelete        CmdType = "delete"
	CmdTryLock       CmdType = "trylock"
	CmdUnlock        CmdType = "unlock"
	CmdTakeover      CmdType = "takeover"
)

// Command is a state-machine input. It is what goes into the Raft log.
type Command struct {
	Type CmdType `json:"type"`
	// Now is the proposer's clock in nanoseconds. See the note above.
	Now     int64  `json:"now"`
	Session uint64 `json:"session,omitempty"`
	TTL     int64  `json:"ttl,omitempty"` // nanoseconds
	Path    string `json:"path,omitempty"`
	Data    []byte `json:"data,omitempty"`

	Ephemeral    bool   `json:"ephemeral,omitempty"`
	MustNotExist bool   `json:"must_not_exist,omitempty"`
	IfVersion    uint64 `json:"if_version,omitempty"`
	FencePath    string `json:"fence_path,omitempty"`
	FenceToken   uint64 `json:"fence_token,omitempty"`
}

// resultCode reports why a command did not take effect.
type resultCode string

const (
	codeOK        resultCode = ""
	codeNoSession resultCode = "no_session"
	codeVersion   resultCode = "version"
	codeFenced    resultCode = "fenced"
	codeNotFound  resultCode = "not_found"
	codeNotHolder resultCode = "not_holder"
	codeNotDue    resultCode = "not_due"
)

// Result is what applying a command returns to its proposer.
type Result struct {
	Code     resultCode `json:"code,omitempty"`
	Version  uint64     `json:"version,omitempty"`
	Session  uint64     `json:"session,omitempty"`
	Acquired bool       `json:"acquired,omitempty"`
	Token    uint64     `json:"token,omitempty"`
	Holder   uint64     `json:"holder,omitempty"`
}

type sessionRec struct {
	ID       uint64 `json:"id"`
	TTL      int64  `json:"ttl"`
	Deadline int64  `json:"deadline"` // logical clock, nanoseconds
}

type fileRec struct {
	Data     []byte `json:"data"`
	Version  uint64 `json:"version"`
	Owner    uint64 `json:"owner,omitempty"`
	ModIndex uint64 `json:"mod_index"`
}

type lockRec struct {
	Holder uint64 `json:"holder"`
	Token  uint64 `json:"token"`
}

type state struct {
	mu       sync.RWMutex
	clock    int64
	sessions map[uint64]*sessionRec
	files    map[string]*fileRec
	locks    map[string]*lockRec
}

func newState() *state {
	return &state{
		sessions: map[uint64]*sessionRec{},
		files:    map[string]*fileRec{},
		locks:    map[string]*lockRec{},
	}
}

func (s *state) advance(now int64) {
	if now > s.clock {
		s.clock = now
	}
}

// fenceOK checks an optional fencing condition.
func (s *state) fenceOK(path string, token uint64) bool {
	if path == "" {
		return true
	}
	l := s.locks[path]
	return l != nil && l.Token == token
}

// apply runs one command. index is the Raft log index (or a counter for the
// local backend); it becomes session IDs and fencing tokens, which makes them
// unique and ordered without any extra state.
func (s *state) apply(c Command, index uint64) (Result, []Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.advance(c.Now)
	var ev []Event

	switch c.Type {
	case CmdOpenSession:
		s.sessions[index] = &sessionRec{ID: index, TTL: c.TTL, Deadline: s.clock + c.TTL}
		return Result{Session: index}, nil

	case CmdKeepAlive:
		sess := s.sessions[c.Session]
		if sess == nil {
			return Result{Code: codeNoSession}, nil
		}
		sess.Deadline = s.clock + sess.TTL
		return Result{}, nil

	case CmdCloseSession:
		if s.sessions[c.Session] == nil {
			return Result{Code: codeNoSession}, nil
		}
		return Result{}, s.dropSession(c.Session, index)

	case CmdExpireSession:
		sess := s.sessions[c.Session]
		if sess == nil {
			return Result{Code: codeNoSession}, nil
		}
		if s.clock < sess.Deadline {
			return Result{Code: codeNotDue}, nil
		}
		return Result{}, s.dropSession(c.Session, index)

	case CmdTakeover:
		// A new leader extends every lease. Without this, the time spent
		// electing it would count against clients that could not have renewed.
		for _, sess := range s.sessions {
			if d := s.clock + sess.TTL; d > sess.Deadline {
				sess.Deadline = d
			}
		}
		return Result{}, nil

	case CmdPut:
		if !s.fenceOK(c.FencePath, c.FenceToken) {
			return Result{Code: codeFenced}, nil
		}
		if c.Ephemeral && s.sessions[c.Session] == nil {
			return Result{Code: codeNoSession}, nil
		}
		f := s.files[c.Path]
		switch {
		case c.MustNotExist && f != nil:
			return Result{Code: codeVersion, Version: f.Version}, nil
		case c.IfVersion != 0 && (f == nil || f.Version != c.IfVersion):
			return Result{Code: codeVersion}, nil
		}
		if f == nil {
			f = &fileRec{}
			s.files[c.Path] = f
		}
		f.Data = append([]byte(nil), c.Data...)
		f.Version++
		f.ModIndex = index
		f.Owner = 0
		if c.Ephemeral {
			f.Owner = c.Session
		}
		return Result{Version: f.Version}, []Event{{Type: EventPut, Path: c.Path, Version: f.Version, Index: index}}

	case CmdDelete:
		if !s.fenceOK(c.FencePath, c.FenceToken) {
			return Result{Code: codeFenced}, nil
		}
		f := s.files[c.Path]
		if f == nil {
			return Result{Code: codeNotFound}, nil
		}
		if c.IfVersion != 0 && f.Version != c.IfVersion {
			return Result{Code: codeVersion, Version: f.Version}, nil
		}
		delete(s.files, c.Path)
		return Result{}, []Event{{Type: EventDelete, Path: c.Path, Index: index}}

	case CmdTryLock:
		if s.sessions[c.Session] == nil {
			return Result{Code: codeNoSession}, nil
		}
		if l := s.locks[c.Path]; l != nil {
			return Result{Acquired: l.Holder == c.Session, Token: l.Token, Holder: l.Holder}, nil
		}
		s.locks[c.Path] = &lockRec{Holder: c.Session, Token: index}
		return Result{Acquired: true, Token: index, Holder: c.Session},
			[]Event{{Type: EventLockAcquired, Path: c.Path, Token: index, Index: index}}

	case CmdUnlock:
		l := s.locks[c.Path]
		if l == nil || l.Holder != c.Session {
			return Result{Code: codeNotHolder}, nil
		}
		delete(s.locks, c.Path)
		return Result{}, []Event{{Type: EventLockReleased, Path: c.Path, Token: l.Token, Index: index}}
	}
	return Result{}, ev
}

// dropSession removes a session along with its locks and ephemeral files, in
// path order so the events are deterministic.
func (s *state) dropSession(id, index uint64) []Event {
	var ev []Event
	var paths []string
	for p, l := range s.locks {
		if l.Holder == id {
			paths = append(paths, p)
		}
	}
	sort.Strings(paths)
	for _, p := range paths {
		ev = append(ev, Event{Type: EventLockReleased, Path: p, Token: s.locks[p].Token, Index: index})
		delete(s.locks, p)
	}
	paths = paths[:0]
	for p, f := range s.files {
		if f.Owner == id {
			paths = append(paths, p)
		}
	}
	sort.Strings(paths)
	for _, p := range paths {
		ev = append(ev, Event{Type: EventDelete, Path: p, Index: index})
		delete(s.files, p)
	}
	delete(s.sessions, id)
	return ev
}

// ---- reads (callers hold no lock; these take the read lock) -----------------

func (s *state) get(path string) (File, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	f := s.files[path]
	if f == nil {
		return File{}, false
	}
	return File{Path: path, Data: append([]byte(nil), f.Data...), Version: f.Version, Owner: f.Owner, ModIndex: f.ModIndex}, true
}

func (s *state) list(dir string) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	prefix := dir + "/"
	if dir == "/" {
		prefix = "/"
	}
	seen := map[string]bool{}
	for p := range s.files {
		if strings.HasPrefix(p, prefix) {
			name := strings.SplitN(p[len(prefix):], "/", 2)[0]
			seen[name] = true
		}
	}
	names := make([]string, 0, len(seen))
	for n := range seen {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

func (s *state) lockToken(path string) (uint64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	l := s.locks[path]
	if l == nil {
		return 0, false
	}
	return l.Token, true
}

// dueSessions returns the sessions whose lease has run out at the given time.
func (s *state) dueSessions(now int64) []uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var ids []uint64
	for id, sess := range s.sessions {
		if now >= sess.Deadline {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func (s *state) logicalClock() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.clock
}

// ---- snapshots ---------------------------------------------------------------

type snapshotData struct {
	Clock    int64                  `json:"clock"`
	Sessions map[uint64]*sessionRec `json:"sessions"`
	Files    map[string]*fileRec    `json:"files"`
	Locks    map[string]*lockRec    `json:"locks"`
}

func (s *state) snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return json.Marshal(snapshotData{Clock: s.clock, Sessions: s.sessions, Files: s.files, Locks: s.locks})
}

func (s *state) restore(b []byte) error {
	var d snapshotData
	if err := json.Unmarshal(b, &d); err != nil {
		return err
	}
	if d.Sessions == nil {
		d.Sessions = map[uint64]*sessionRec{}
	}
	if d.Files == nil {
		d.Files = map[string]*fileRec{}
	}
	if d.Locks == nil {
		d.Locks = map[string]*lockRec{}
	}
	s.mu.Lock()
	s.clock, s.sessions, s.files, s.locks = d.Clock, d.Sessions, d.Files, d.Locks
	s.mu.Unlock()
	return nil
}
