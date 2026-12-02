package lockservice

import (
	"context"
	"errors"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "github.com/tusharshrivastava62/bigtable-go/internal/proto"
)

const errDomain = "bigtable-go.lockservice"

// Error reasons carried in a google.rpc.ErrorInfo so a client can rebuild the
// exact sentinel error on the far side of the wire.
const (
	reasonNotLeader       = "NOT_LEADER"
	reasonSessionExpired  = "SESSION_EXPIRED"
	reasonVersionMismatch = "VERSION_MISMATCH"
	reasonFenced          = "FENCED"
	reasonNotFound        = "NOT_FOUND"
	reasonNotHolder       = "NOT_HOLDER"
	reasonInvalidPath     = "INVALID_PATH"
	reasonTooLarge        = "TOO_LARGE"
	reasonClosed          = "CLOSED"
)

var reasonTable = []struct {
	err    error
	code   codes.Code
	reason string
}{
	{ErrNotLeader, codes.Unavailable, reasonNotLeader},
	{ErrSessionExpired, codes.NotFound, reasonSessionExpired},
	{ErrVersionMismatch, codes.Aborted, reasonVersionMismatch},
	{ErrFenced, codes.FailedPrecondition, reasonFenced},
	{ErrNotFound, codes.NotFound, reasonNotFound},
	{ErrNotHolder, codes.FailedPrecondition, reasonNotHolder},
	{ErrInvalidPath, codes.InvalidArgument, reasonInvalidPath},
	{ErrTooLarge, codes.InvalidArgument, reasonTooLarge},
	{ErrClosed, codes.Unavailable, reasonClosed},
}

// toStatus converts a Store error into a gRPC status with a reason attached.
func toStatus(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	}
	for _, r := range reasonTable {
		if !errors.Is(err, r.err) {
			continue
		}
		info := &errdetails.ErrorInfo{Reason: r.reason, Domain: errDomain}
		var nl *NotLeaderError
		if errors.As(err, &nl) && nl.Leader != "" {
			info.Metadata = map[string]string{"leader": nl.Leader}
		}
		st, derr := status.New(r.code, err.Error()).WithDetails(info)
		if derr != nil {
			return status.Error(r.code, err.Error())
		}
		return st.Err()
	}
	return status.Error(codes.Internal, err.Error())
}

// fromStatus is the inverse of toStatus. Anything it cannot place that looks
// like a connectivity problem becomes ErrUnavailable, which callers retry.
func fromStatus(err error) error {
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	for _, d := range st.Details() {
		info, ok := d.(*errdetails.ErrorInfo)
		if !ok || info.Domain != errDomain {
			continue
		}
		if info.Reason == reasonNotLeader {
			return &NotLeaderError{Leader: info.Metadata["leader"]}
		}
		for _, r := range reasonTable {
			if r.reason == info.Reason {
				return r.err
			}
		}
	}
	switch st.Code() {
	case codes.DeadlineExceeded:
		return context.DeadlineExceeded
	case codes.Canceled:
		return context.Canceled
	case codes.Unavailable:
		return ErrUnavailable
	}
	return err
}

// ---- server -----------------------------------------------------------------

// GRPCServer exposes a Store over gRPC. Register it on the server of any
// process that hosts a lock service node.
type GRPCServer struct {
	pb.UnimplementedLockServiceServer
	store Store
}

// NewGRPCServer wraps a Store.
func NewGRPCServer(store Store) *GRPCServer { return &GRPCServer{store: store} }

// RegisterGRPC registers the lock service on a gRPC server.
func RegisterGRPC(srv *grpc.Server, store Store) {
	pb.RegisterLockServiceServer(srv, NewGRPCServer(store))
}

func (s *GRPCServer) OpenSession(ctx context.Context, r *pb.OpenSessionRequest) (*pb.OpenSessionResponse, error) {
	id, err := s.store.OpenSession(ctx, time.Duration(r.TtlNanos))
	if err != nil {
		return nil, toStatus(err)
	}
	return &pb.OpenSessionResponse{Session: id}, nil
}

func (s *GRPCServer) KeepAlive(ctx context.Context, r *pb.SessionRequest) (*pb.Empty, error) {
	return &pb.Empty{}, toStatus(s.store.KeepAlive(ctx, r.Session))
}

func (s *GRPCServer) CloseSession(ctx context.Context, r *pb.SessionRequest) (*pb.Empty, error) {
	return &pb.Empty{}, toStatus(s.store.CloseSession(ctx, r.Session))
}

func (s *GRPCServer) Put(ctx context.Context, r *pb.PutRequest) (*pb.PutResponse, error) {
	opts := PutOptions{Ephemeral: r.Ephemeral, Session: r.Session, MustNotExist: r.MustNotExist, IfVersion: r.IfVersion}
	if r.FencePath != "" {
		opts.Fence = &Fence{Path: r.FencePath, Token: r.FenceToken}
	}
	v, err := s.store.Put(ctx, r.Path, r.Data, opts)
	if err != nil {
		return nil, toStatus(err)
	}
	return &pb.PutResponse{Version: v}, nil
}

func (s *GRPCServer) Get(ctx context.Context, r *pb.GetRequest) (*pb.GetResponse, error) {
	f, err := s.store.Get(ctx, r.Path)
	if err != nil {
		return nil, toStatus(err)
	}
	return &pb.GetResponse{Path: f.Path, Data: f.Data, Version: f.Version, Owner: f.Owner, ModIndex: f.ModIndex}, nil
}

func (s *GRPCServer) Delete(ctx context.Context, r *pb.DeleteRequest) (*pb.Empty, error) {
	opts := DeleteOptions{IfVersion: r.IfVersion}
	if r.FencePath != "" {
		opts.Fence = &Fence{Path: r.FencePath, Token: r.FenceToken}
	}
	return &pb.Empty{}, toStatus(s.store.Delete(ctx, r.Path, opts))
}

func (s *GRPCServer) List(ctx context.Context, r *pb.ListRequest) (*pb.ListResponse, error) {
	names, err := s.store.List(ctx, r.Dir)
	if err != nil {
		return nil, toStatus(err)
	}
	return &pb.ListResponse{Names: names}, nil
}

func (s *GRPCServer) TryLock(ctx context.Context, r *pb.TryLockRequest) (*pb.TryLockResponse, error) {
	res, err := s.store.TryLock(ctx, r.Path, r.Session)
	if err != nil {
		return nil, toStatus(err)
	}
	return &pb.TryLockResponse{Acquired: res.Acquired, Token: res.Token, Holder: res.Holder}, nil
}

func (s *GRPCServer) Unlock(ctx context.Context, r *pb.UnlockRequest) (*pb.Empty, error) {
	return &pb.Empty{}, toStatus(s.store.Unlock(ctx, r.Path, r.Session))
}

func (s *GRPCServer) CheckLock(ctx context.Context, r *pb.CheckLockRequest) (*pb.Empty, error) {
	return &pb.Empty{}, toStatus(s.store.CheckLock(ctx, r.Path, r.Token))
}

func (s *GRPCServer) Watch(r *pb.WatchRequest, stream pb.LockService_WatchServer) error {
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	events, err := s.store.Watch(ctx, r.Path)
	if err != nil {
		return toStatus(err)
	}
	// The first message tells the client the watch is registered, so it can
	// read state knowing no later change will be missed.
	if err := stream.Send(&pb.WatchEvent{Type: 0}); err != nil {
		return err
	}
	for ev := range events {
		out := &pb.WatchEvent{Type: int32(ev.Type), Path: ev.Path, Version: ev.Version, Token: ev.Token, Index: ev.Index}
		if err := stream.Send(out); err != nil {
			return err
		}
	}
	if err := stream.Context().Err(); err != nil {
		return nil
	}
	// The store ended the watch (leadership lost, or the watcher lagged). Say
	// so; the client reconnects and tells its consumer to resync.
	return status.Error(codes.Unavailable, "watch ended")
}

// ---- client -----------------------------------------------------------------

// grpcStore is a Store over one lock service endpoint.
type grpcStore struct {
	conn *grpc.ClientConn
	c    pb.LockServiceClient
}

var _ Store = (*grpcStore)(nil)

// NewRemoteStore returns a Store over the lock service nodes at addrs. It
// follows the leader across elections like ClusterClient does.
//
// TLS skipped for benchmarking; use credentials.NewTLS in production.
func NewRemoteStore(addrs []string) (*FailoverStore, error) {
	stores := make([]Store, 0, len(addrs))
	for _, a := range addrs {
		conn, err := grpc.NewClient(a, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			for _, s := range stores {
				s.Close()
			}
			return nil, err
		}
		stores = append(stores, &grpcStore{conn: conn, c: pb.NewLockServiceClient(conn)})
	}
	f := NewFailoverStore(func() []Store { return stores })
	f.closer = func() error {
		var first error
		for _, s := range stores {
			if err := s.Close(); err != nil && first == nil {
				first = err
			}
		}
		return first
	}
	return f, nil
}

func (g *grpcStore) OpenSession(ctx context.Context, ttl time.Duration) (uint64, error) {
	r, err := g.c.OpenSession(ctx, &pb.OpenSessionRequest{TtlNanos: int64(ttl)})
	if err != nil {
		return 0, fromStatus(err)
	}
	return r.Session, nil
}

func (g *grpcStore) KeepAlive(ctx context.Context, id uint64) error {
	_, err := g.c.KeepAlive(ctx, &pb.SessionRequest{Session: id})
	return fromStatus(err)
}

func (g *grpcStore) CloseSession(ctx context.Context, id uint64) error {
	_, err := g.c.CloseSession(ctx, &pb.SessionRequest{Session: id})
	return fromStatus(err)
}

func (g *grpcStore) Put(ctx context.Context, path string, data []byte, o PutOptions) (uint64, error) {
	req := &pb.PutRequest{
		Path: path, Data: data, Ephemeral: o.Ephemeral, Session: o.Session,
		MustNotExist: o.MustNotExist, IfVersion: o.IfVersion,
	}
	if o.Fence != nil {
		req.FencePath, req.FenceToken = o.Fence.Path, o.Fence.Token
	}
	r, err := g.c.Put(ctx, req)
	if err != nil {
		return 0, fromStatus(err)
	}
	return r.Version, nil
}

func (g *grpcStore) Get(ctx context.Context, path string) (File, error) {
	r, err := g.c.Get(ctx, &pb.GetRequest{Path: path})
	if err != nil {
		return File{}, fromStatus(err)
	}
	return File{Path: r.Path, Data: r.Data, Version: r.Version, Owner: r.Owner, ModIndex: r.ModIndex}, nil
}

func (g *grpcStore) Delete(ctx context.Context, path string, o DeleteOptions) error {
	req := &pb.DeleteRequest{Path: path, IfVersion: o.IfVersion}
	if o.Fence != nil {
		req.FencePath, req.FenceToken = o.Fence.Path, o.Fence.Token
	}
	_, err := g.c.Delete(ctx, req)
	return fromStatus(err)
}

func (g *grpcStore) List(ctx context.Context, dir string) ([]string, error) {
	r, err := g.c.List(ctx, &pb.ListRequest{Dir: dir})
	if err != nil {
		return nil, fromStatus(err)
	}
	return r.Names, nil
}

func (g *grpcStore) TryLock(ctx context.Context, path string, session uint64) (LockResult, error) {
	r, err := g.c.TryLock(ctx, &pb.TryLockRequest{Path: path, Session: session})
	if err != nil {
		return LockResult{}, fromStatus(err)
	}
	return LockResult{Acquired: r.Acquired, Token: r.Token, Holder: r.Holder}, nil
}

func (g *grpcStore) Unlock(ctx context.Context, path string, session uint64) error {
	_, err := g.c.Unlock(ctx, &pb.UnlockRequest{Path: path, Session: session})
	return fromStatus(err)
}

func (g *grpcStore) CheckLock(ctx context.Context, path string, token uint64) error {
	_, err := g.c.CheckLock(ctx, &pb.CheckLockRequest{Path: path, Token: token})
	return fromStatus(err)
}

func (g *grpcStore) Watch(ctx context.Context, path string) (<-chan Event, error) {
	stream, err := g.c.Watch(ctx, &pb.WatchRequest{Path: path})
	if err != nil {
		return nil, fromStatus(err)
	}
	// Wait for the registration message so an error (not the leader) is
	// reported here rather than as a silently closed channel.
	if _, err := stream.Recv(); err != nil {
		return nil, fromStatus(err)
	}
	out := make(chan Event, 256)
	go func() {
		defer close(out)
		for {
			ev, err := stream.Recv()
			if err != nil {
				return
			}
			select {
			case out <- Event{Type: EventType(ev.Type), Path: ev.Path, Version: ev.Version, Token: ev.Token, Index: ev.Index}:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}

func (g *grpcStore) Close() error { return g.conn.Close() }
