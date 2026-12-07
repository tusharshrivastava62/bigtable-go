package linearize

import (
	"errors"
	"testing"
	"time"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	"github.com/tusharshrivastava62/bigtable-go/internal/client"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
)

func w(c int, row, v string, call, ret int64) client.Op {
	return client.Op{Client: c, Kind: client.KindMutate, Row: row, Mutations: []tablet.Mutation{tablet.Set("f", "q", []byte(v))}, Call: call, Return: ret}
}

func incr(c int, row string, d, call, ret int64) client.Op {
	return client.Op{Client: c, Kind: client.KindMutate, Row: row, Mutations: []tablet.Mutation{tablet.Increment("f", "q", d)}, Call: call, Return: ret}
}

func r(c int, row string, got *string, call, ret int64) client.Op {
	op := client.Op{Client: c, Kind: client.KindRead, Row: row, Call: call, Return: ret}
	if got != nil {
		op.Cells = []cell.Cell{{Key: cell.Key{Row: row, Family: "f", Qualifier: "q"}, Value: []byte(*got)}}
	}
	return op
}

func unknown(op client.Op) client.Op { op.Err = errors.New("timed out"); return op }

func str(s string) *string { return &s }

func check(ops ...client.Op) Result { return Check(ops, "f", "q", 10*time.Second) }

func TestAcceptsLinearizableHistories(t *testing.T) {
	for name, ops := range map[string][]client.Op{
		"read after write":    {w(0, "a", "1", 1, 2), r(1, "a", str("1"), 3, 4)},
		"read of nothing":     {r(0, "a", nil, 1, 2)},
		"overlapping reads":   {w(0, "a", "1", 1, 10), r(1, "a", nil, 2, 3), r(2, "a", str("1"), 4, 5)},
		"later write wins":    {w(0, "a", "1", 1, 2), w(1, "a", "2", 3, 4), r(2, "a", str("2"), 5, 6)},
		"counter":             {incr(0, "a", 1, 1, 2), incr(1, "a", 2, 3, 4), r(2, "a", str(string(tablet.EncodeCounter(3))), 5, 6)},
		"rows are separate":   {w(0, "a", "1", 1, 2), r(1, "b", nil, 3, 4)},
		"unknown, applied":    {unknown(w(0, "a", "1", 1, 2)), r(1, "a", str("1"), 5, 6)},
		"unknown, not":        {unknown(w(0, "a", "1", 1, 2)), r(1, "a", nil, 5, 6)},
		"unknown, late":       {unknown(w(0, "a", "1", 1, 2)), r(1, "a", nil, 5, 6), r(1, "a", str("1"), 7, 8)},
		"failed read ignored": {w(0, "a", "1", 1, 2), func() client.Op { o := r(1, "a", nil, 3, 4); o.Err = errors.New("x"); return o }()},
		"definite failure":    {func() client.Op { o := w(0, "a", "1", 1, 2); o.Err = errors.New("x"); o.Definite = true; return o }(), r(1, "a", nil, 3, 4)},
	} {
		t.Run(name, func(t *testing.T) {
			if res := check(ops...); !res.Ok {
				t.Errorf("rejected: %v", res.Violations)
			}
		})
	}
}

func TestRejectsViolations(t *testing.T) {
	for name, ops := range map[string][]client.Op{
		"lost acknowledged write": {w(0, "a", "1", 1, 2), r(1, "a", nil, 3, 4)},
		"stale read":              {w(0, "a", "1", 1, 2), w(1, "a", "2", 3, 4), r(2, "a", str("1"), 5, 6)},
		"value out of nowhere":    {r(0, "a", str("x"), 1, 2)},
		"reads go backwards":      {w(0, "a", "1", 1, 20), r(1, "a", str("1"), 2, 3), r(2, "a", nil, 4, 5)},
		"increment applied twice": {incr(0, "a", 1, 1, 2), r(1, "a", str(string(tablet.EncodeCounter(2))), 3, 4)},
		"unknown write reappears": {unknown(w(0, "a", "1", 1, 2)), r(1, "a", str("1"), 3, 4), r(1, "a", nil, 5, 6)},
		"two writes, one order":   {w(0, "a", "1", 1, 2), w(1, "a", "2", 3, 4), r(2, "a", str("2"), 5, 6), r(3, "a", str("1"), 7, 8)},
	} {
		t.Run(name, func(t *testing.T) {
			res := check(ops...)
			if res.Ok || len(res.Violations) != 1 {
				t.Errorf("accepted a history that is not linearizable")
			}
		})
	}
}

func TestRejectsACellFromAnotherRow(t *testing.T) {
	op := r(1, "a", str("1"), 3, 4)
	op.Cells[0].Key.Row = "b"
	if res := check(w(0, "a", "1", 1, 2), op); res.Ok {
		t.Error("accepted a read that returned another row's cell")
	}
}

func TestRowsAreCheckedSeparately(t *testing.T) {
	res := check(w(0, "a", "1", 1, 2), r(1, "a", nil, 3, 4), w(0, "b", "1", 1, 2), r(1, "b", str("1"), 3, 4))
	if res.Ok || res.Rows != 2 || len(res.Violations) != 1 {
		t.Errorf("result %+v", res)
	}
}
