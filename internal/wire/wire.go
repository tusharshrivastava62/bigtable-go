// Package wire converts between the gRPC messages and the types the tablet and
// client packages use, and carries tablet errors across the wire.
package wire

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	pb "github.com/tusharshrivastava62/bigtable-go/internal/proto"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
)

const errDomain = "bigtable-go.tablet"

// Reasons carried in a google.rpc.ErrorInfo.
const (
	ReasonWrongTablet   = "WRONG_TABLET"
	ReasonUnknownFamily = "UNKNOWN_FAMILY"
	ReasonNotCounter    = "NOT_COUNTER"
	ReasonEmpty         = "EMPTY_MUTATION"
	ReasonNotServing    = "NOT_SERVING"
	ReasonStaleMaster   = "STALE_MASTER"
)

var (
	// ErrNotServing is returned by a server that has lost its lease or is
	// shutting down.
	ErrNotServing = errors.New("tablet server is not serving")
	// ErrStaleMaster is returned to a master that is no longer the master.
	ErrStaleMaster = errors.New("request from a master that has been replaced")
)

var table = []struct {
	err    error
	code   codes.Code
	reason string
}{
	{tablet.ErrWrongTablet, codes.FailedPrecondition, ReasonWrongTablet},
	{tablet.ErrUnknownFamily, codes.InvalidArgument, ReasonUnknownFamily},
	{tablet.ErrNotCounter, codes.FailedPrecondition, ReasonNotCounter},
	{tablet.ErrEmptyMutation, codes.InvalidArgument, ReasonEmpty},
	{ErrNotServing, codes.Unavailable, ReasonNotServing},
	{tablet.ErrClosed, codes.Unavailable, ReasonNotServing},
	{ErrStaleMaster, codes.FailedPrecondition, ReasonStaleMaster},
}

// ToStatus converts a server-side error into a gRPC status carrying a reason.
func ToStatus(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok && status.Code(err) != codes.Unknown {
		return err
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	}
	for _, r := range table {
		if errors.Is(err, r.err) {
			st, derr := status.New(r.code, err.Error()).WithDetails(&errdetails.ErrorInfo{Reason: r.reason, Domain: errDomain})
			if derr != nil {
				return status.Error(r.code, err.Error())
			}
			return st.Err()
		}
	}
	return status.Error(codes.Internal, err.Error())
}

// Reason returns the ErrorInfo reason of a gRPC error, or "".
func Reason(err error) string {
	st, ok := status.FromError(err)
	if !ok {
		return ""
	}
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info.Domain == errDomain {
			return info.Reason
		}
	}
	return ""
}

// FromStatus turns a client-side gRPC error back into the tablet sentinel it
// came from, where there is one.
func FromStatus(err error) error {
	reason := Reason(err)
	for _, r := range table {
		if r.reason == reason {
			return fmt.Errorf("%w (%s)", r.err, status.Convert(err).Message())
		}
	}
	return err
}

// IsWrongTablet reports whether err says the server does not serve the tablet.
func IsWrongTablet(err error) bool { return Reason(err) == ReasonWrongTablet }

// ---- values -------------------------------------------------------------------

func CellToProto(c cell.Cell) *pb.Cell {
	return &pb.Cell{
		Row: c.Key.Row, Family: c.Key.Family, Qualifier: c.Key.Qualifier,
		TimestampMicros: c.Key.Timestamp, Value: c.Value,
	}
}

func CellFromProto(c *pb.Cell) cell.Cell {
	return cell.Cell{
		Key:   cell.Key{Row: c.Row, Family: c.Family, Qualifier: c.Qualifier, Timestamp: c.TimestampMicros, Kind: cell.KindPut},
		Value: c.Value,
	}
}

func ReadOptionsToProto(o tablet.ReadOptions) *pb.ReadOptions {
	out := &pb.ReadOptions{MaxVersions: int32(o.MaxVersions)}
	for _, c := range o.Columns {
		out.Columns = append(out.Columns, &pb.ColumnFilter{Family: c.Family, Qualifier: c.Qualifier, AnyQualifier: c.AnyQualifier})
	}
	if o.Start != 0 || o.End != 0 {
		out.TimeRange = &pb.TimeRange{StartMicros: o.Start, EndMicros: o.End}
	}
	return out
}

func ReadOptionsFromProto(o *pb.ReadOptions) tablet.ReadOptions {
	if o == nil {
		return tablet.ReadOptions{}
	}
	out := tablet.ReadOptions{MaxVersions: int(o.MaxVersions)}
	for _, c := range o.Columns {
		out.Columns = append(out.Columns, tablet.ColumnFilter{Family: c.Family, Qualifier: c.Qualifier, AnyQualifier: c.AnyQualifier})
	}
	if o.TimeRange != nil {
		out.Start, out.End = o.TimeRange.StartMicros, o.TimeRange.EndMicros
	}
	return out
}

func MutationToProto(m tablet.Mutation) (*pb.Mutation, error) {
	switch m.Op {
	case tablet.OpSet:
		return &pb.Mutation{Op: &pb.Mutation_SetCell{SetCell: &pb.SetCell{
			Family: m.Family, Qualifier: m.Qualifier, TimestampMicros: m.Timestamp, Value: m.Value}}}, nil
	case tablet.OpDeleteColumn:
		return &pb.Mutation{Op: &pb.Mutation_DeleteColumn{DeleteColumn: &pb.DeleteColumn{
			Family: m.Family, Qualifier: m.Qualifier, TimestampMicros: m.Timestamp}}}, nil
	case tablet.OpDeleteFamily:
		return &pb.Mutation{Op: &pb.Mutation_DeleteFamily{DeleteFamily: &pb.DeleteFamily{
			Family: m.Family, TimestampMicros: m.Timestamp}}}, nil
	case tablet.OpDeleteRow:
		return &pb.Mutation{Op: &pb.Mutation_DeleteRow{DeleteRow: &pb.DeleteRow{TimestampMicros: m.Timestamp}}}, nil
	case tablet.OpIncrement:
		return &pb.Mutation{Op: &pb.Mutation_Increment{Increment: &pb.Increment{
			Family: m.Family, Qualifier: m.Qualifier, Delta: m.Delta}}}, nil
	}
	return nil, fmt.Errorf("wire: unknown mutation op %d", m.Op)
}

func MutationFromProto(m *pb.Mutation) (tablet.Mutation, error) {
	switch op := m.GetOp().(type) {
	case *pb.Mutation_SetCell:
		c := op.SetCell
		return tablet.Mutation{Op: tablet.OpSet, Family: c.Family, Qualifier: c.Qualifier, Timestamp: c.TimestampMicros, Value: c.Value}, nil
	case *pb.Mutation_DeleteColumn:
		c := op.DeleteColumn
		return tablet.Mutation{Op: tablet.OpDeleteColumn, Family: c.Family, Qualifier: c.Qualifier, Timestamp: c.TimestampMicros}, nil
	case *pb.Mutation_DeleteFamily:
		return tablet.Mutation{Op: tablet.OpDeleteFamily, Family: op.DeleteFamily.Family, Timestamp: op.DeleteFamily.TimestampMicros}, nil
	case *pb.Mutation_DeleteRow:
		return tablet.Mutation{Op: tablet.OpDeleteRow, Timestamp: op.DeleteRow.TimestampMicros}, nil
	case *pb.Mutation_Increment:
		c := op.Increment
		return tablet.Mutation{Op: tablet.OpIncrement, Family: c.Family, Qualifier: c.Qualifier, Delta: c.Delta}, nil
	}
	return tablet.Mutation{}, status.Error(codes.InvalidArgument, "mutation has no operation")
}
