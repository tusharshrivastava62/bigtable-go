package lockservice

import (
	"context"
	"time"
)

// engine is what a backend provides: a way to commit a command and a way to
// read the state linearizably. The Raft node and the single-node store are the
// two engines; everything above them is shared.
type engine interface {
	// propose durably applies a command and returns its result. The engine
	// stamps the command's clock.
	propose(ctx context.Context, c Command) (Result, error)
	// read returns the state after any command acknowledged before the call.
	read(ctx context.Context) (*state, error)
	watch(ctx context.Context, path string) (<-chan Event, error)
}

type service struct{ eng engine }

func resultErr(r Result) error {
	switch r.Code {
	case codeOK:
		return nil
	case codeNoSession:
		return ErrSessionExpired
	case codeVersion:
		return ErrVersionMismatch
	case codeFenced:
		return ErrFenced
	case codeNotFound:
		return ErrNotFound
	case codeNotHolder:
		return ErrNotHolder
	}
	return nil
}

func (s *service) do(ctx context.Context, c Command) (Result, error) {
	r, err := s.eng.propose(ctx, c)
	if err != nil {
		return Result{}, err
	}
	return r, resultErr(r)
}

func (s *service) OpenSession(ctx context.Context, ttl time.Duration) (uint64, error) {
	r, err := s.do(ctx, Command{Type: CmdOpenSession, TTL: int64(ttl)})
	return r.Session, err
}

func (s *service) KeepAlive(ctx context.Context, session uint64) error {
	_, err := s.do(ctx, Command{Type: CmdKeepAlive, Session: session})
	return err
}

func (s *service) CloseSession(ctx context.Context, session uint64) error {
	_, err := s.do(ctx, Command{Type: CmdCloseSession, Session: session})
	return err
}

func (s *service) Put(ctx context.Context, path string, data []byte, opts PutOptions) (uint64, error) {
	if err := validatePath(path); err != nil {
		return 0, err
	}
	if len(data) > MaxFileSize {
		return 0, ErrTooLarge
	}
	c := Command{
		Type: CmdPut, Path: path, Data: data, Session: opts.Session, Ephemeral: opts.Ephemeral,
		MustNotExist: opts.MustNotExist, IfVersion: opts.IfVersion,
	}
	if opts.Fence != nil {
		c.FencePath, c.FenceToken = opts.Fence.Path, opts.Fence.Token
	}
	r, err := s.do(ctx, c)
	return r.Version, err
}

func (s *service) Get(ctx context.Context, path string) (File, error) {
	if err := validatePath(path); err != nil {
		return File{}, err
	}
	st, err := s.eng.read(ctx)
	if err != nil {
		return File{}, err
	}
	f, ok := st.get(path)
	if !ok {
		return File{}, ErrNotFound
	}
	return f, nil
}

func (s *service) Delete(ctx context.Context, path string, opts DeleteOptions) error {
	if err := validatePath(path); err != nil {
		return err
	}
	c := Command{Type: CmdDelete, Path: path, IfVersion: opts.IfVersion}
	if opts.Fence != nil {
		c.FencePath, c.FenceToken = opts.Fence.Path, opts.Fence.Token
	}
	_, err := s.do(ctx, c)
	return err
}

func (s *service) List(ctx context.Context, dir string) ([]string, error) {
	if err := validatePath(dir); err != nil {
		return nil, err
	}
	st, err := s.eng.read(ctx)
	if err != nil {
		return nil, err
	}
	return st.list(dir), nil
}

func (s *service) TryLock(ctx context.Context, path string, session uint64) (LockResult, error) {
	if err := validatePath(path); err != nil {
		return LockResult{}, err
	}
	r, err := s.do(ctx, Command{Type: CmdTryLock, Path: path, Session: session})
	return LockResult{Acquired: r.Acquired, Token: r.Token, Holder: r.Holder}, err
}

func (s *service) Unlock(ctx context.Context, path string, session uint64) error {
	if err := validatePath(path); err != nil {
		return err
	}
	_, err := s.do(ctx, Command{Type: CmdUnlock, Path: path, Session: session})
	return err
}

func (s *service) CheckLock(ctx context.Context, path string, token uint64) error {
	if err := validatePath(path); err != nil {
		return err
	}
	st, err := s.eng.read(ctx)
	if err != nil {
		return err
	}
	if cur, ok := st.lockToken(path); !ok || cur != token {
		return ErrFenced
	}
	return nil
}

func (s *service) Watch(ctx context.Context, path string) (<-chan Event, error) {
	if err := validatePath(path); err != nil {
		return nil, err
	}
	return s.eng.watch(ctx, path)
}

// expireDue proposes the expiry of every session whose lease has run out. The
// state machine decides whether each is really due when the command is applied.
func expireDue(ctx context.Context, eng engine, st *state, now int64) {
	for _, id := range st.dueSessions(now) {
		eng.propose(ctx, Command{Type: CmdExpireSession, Session: id})
	}
}
