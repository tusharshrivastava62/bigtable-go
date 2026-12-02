package master

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/tusharshrivastava62/bigtable-go/internal/lockservice"
	"github.com/tusharshrivastava62/bigtable-go/internal/metadata"
	pb "github.com/tusharshrivastava62/bigtable-go/internal/proto"
)

type rpc struct {
	pb.UnimplementedMasterServer
	m *Master
}

func toStatus(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrNotActive):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, ErrTableExists):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, ErrNoSuchTable):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, metadata.ErrBadTableName):
		return status.Error(codes.InvalidArgument, err.Error())
	}
	return status.Error(codes.Internal, err.Error())
}

func (r *rpc) CreateTable(ctx context.Context, req *pb.CreateTableRequest) (*pb.CreateTableResponse, error) {
	if !r.m.Active() {
		return nil, toStatus(ErrNotActive)
	}
	return &pb.CreateTableResponse{}, toStatus(r.m.CreateTable(ctx, req))
}

func (r *rpc) DeleteTable(ctx context.Context, req *pb.DeleteTableRequest) (*pb.DeleteTableResponse, error) {
	if !r.m.Active() {
		return nil, toStatus(ErrNotActive)
	}
	return &pb.DeleteTableResponse{}, toStatus(r.m.DeleteTable(ctx, req.Table))
}

// ReportSplit is a tablet server telling the master it split a tablet. The split
// is already committed in METADATA and the server is already serving both halves,
// so the report only hurries the master's next look at METADATA. If it is lost,
// the periodic scan finds the new tablet anyway (Section 5.2).
func (r *rpc) ReportSplit(ctx context.Context, req *pb.ReportSplitRequest) (*pb.ReportSplitResponse, error) {
	if !r.m.Active() {
		return nil, toStatus(ErrNotActive)
	}
	r.m.Stats.SplitsReported.Add(1)
	r.m.ScanNow()
	return &pb.ReportSplitResponse{}, nil
}

// Connect returns a client for the active master, found through the lock
// service. Call the returned function to close it.
func Connect(ctx context.Context, lock lockservice.Store) (pb.MasterClient, func(), error) {
	f, err := lock.Get(ctx, metadata.MasterInfoPath)
	if err != nil {
		return nil, nil, fmt.Errorf("master: no active master: %w", err)
	}
	conn, err := grpc.NewClient(string(f.Data), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, nil, err
	}
	return pb.NewMasterClient(conn), func() { conn.Close() }, nil
}
