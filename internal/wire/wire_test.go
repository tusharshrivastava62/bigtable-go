package wire

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
)

func TestMutationRoundTrip(t *testing.T) {
	for _, m := range []tablet.Mutation{
		tablet.Set("f", "q", []byte("v")),
		tablet.SetAt("f", "", 77, []byte{0, 1, 2}),
		tablet.DeleteColumn("f", "q"),
		tablet.DeleteColumnAt("f", "q", 9),
		tablet.DeleteFamily("f"),
		tablet.DeleteFamilyAt("f", 9),
		tablet.DeleteRow(),
		tablet.DeleteRowAt(9),
		tablet.Increment("f", "n", -3),
	} {
		pm, err := MutationToProto(m)
		if err != nil {
			t.Fatalf("%+v: %v", m, err)
		}
		got, err := MutationFromProto(pm)
		if err != nil || !reflect.DeepEqual(got, m) {
			t.Errorf("round trip of %+v = %+v, %v", m, got, err)
		}
	}
	if _, err := MutationToProto(tablet.Mutation{Op: 99}); err == nil {
		t.Error("unknown op accepted")
	}
	if _, err := MutationFromProto(nil); err == nil {
		t.Error("empty mutation accepted")
	}
}

func TestReadOptionsRoundTrip(t *testing.T) {
	for _, o := range []tablet.ReadOptions{
		{},
		{MaxVersions: tablet.AllVersions},
		{MaxVersions: 3, Start: 5, End: 10, Columns: []tablet.ColumnFilter{
			{Family: "a", Qualifier: ""},      // the empty-qualifier column
			{Family: "b", AnyQualifier: true}, // a whole family
			{Family: "c", Qualifier: "x"},
		}},
	} {
		got := ReadOptionsFromProto(ReadOptionsToProto(o))
		if !reflect.DeepEqual(got, o) {
			t.Errorf("round trip of %+v = %+v", o, got)
		}
	}
	if !reflect.DeepEqual(ReadOptionsFromProto(nil), tablet.ReadOptions{}) {
		t.Error("nil options should mean defaults")
	}
}

func TestCellRoundTrip(t *testing.T) {
	c := cell.Cell{Key: cell.Key{Row: "r", Family: "f", Qualifier: "q", Timestamp: 5, Kind: cell.KindPut}, Value: []byte("v")}
	if got := CellFromProto(CellToProto(c)); !reflect.DeepEqual(got, c) {
		t.Errorf("= %+v", got)
	}
}

func TestErrorsSurviveTheWire(t *testing.T) {
	for _, want := range []error{
		tablet.ErrWrongTablet, tablet.ErrUnknownFamily, tablet.ErrNotCounter,
		tablet.ErrEmptyMutation, ErrNotServing,
	} {
		wrapped := ToStatus(want)
		if _, ok := status.FromError(wrapped); !ok {
			t.Fatalf("%v: not a gRPC status", want)
		}
		if got := FromStatus(wrapped); !errors.Is(got, want) {
			t.Errorf("%v came back as %v", want, got)
		}
	}
	if !IsWrongTablet(ToStatus(tablet.ErrWrongTablet)) || IsWrongTablet(ToStatus(tablet.ErrUnknownFamily)) {
		t.Error("IsWrongTablet")
	}
	if c := status.Code(ToStatus(tablet.ErrWrongTablet)); c != codes.FailedPrecondition {
		t.Errorf("wrong tablet code = %v", c)
	}
	if c := status.Code(ToStatus(ErrNotServing)); c != codes.Unavailable {
		t.Errorf("not serving code = %v", c)
	}
	if c := status.Code(ToStatus(context.DeadlineExceeded)); c != codes.DeadlineExceeded {
		t.Errorf("deadline code = %v", c)
	}
	if c := status.Code(ToStatus(errors.New("boom"))); c != codes.Internal {
		t.Errorf("unknown error code = %v", c)
	}
	if ToStatus(nil) != nil {
		t.Error("nil must stay nil")
	}
}
