// Package linearize checks a client's operation history against the single-row
// guarantee the paper gives: every read and write of one row behaves as if it
// happened at one instant between its call and its return, in an order every
// client agrees on.
//
// Rows are independent, so each row's operations are checked on their own with
// Porcupine. The model covers one column. Its state is the column's latest
// value, or nothing.
//
// A mutation that failed in a way that leaves open whether it was applied (a
// timeout, a lost response, giving up) is modelled as one that may have taken
// effect at any moment after it was called, or not at all. A mutation that was
// refused before anything was written, and a read that failed, are left out.
package linearize

import (
	"encoding/binary"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/tusharshrivastava62/bigtable-go/internal/client"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
)

type stepKind int

const (
	stepSet stepKind = iota + 1
	stepIncrement
	stepClear // delete the column, its family or the row
)

type step struct {
	kind  stepKind
	value string
	delta int64
}

type input struct {
	row   string
	read  bool
	steps []step
}

type output struct {
	unknown bool // a mutation whose outcome is not known
	present bool // for a read: whether the column had a value
	value   string
}

type state struct {
	present bool
	value   string
}

func (s state) String() string {
	if !s.present {
		return "<none>"
	}
	return describeValue(s.value)
}

func describeValue(v string) string {
	if len(v) == 8 {
		return fmt.Sprintf("%q/%d", v, int64(binary.BigEndian.Uint64([]byte(v))))
	}
	if len(v) > 28 {
		return fmt.Sprintf("%q...(%d bytes)", v[:28], len(v))
	}
	return fmt.Sprintf("%q", v)
}

func apply(s state, steps []step) (state, bool) {
	for _, st := range steps {
		switch st.kind {
		case stepSet:
			s = state{true, st.value}
		case stepClear:
			s = state{}
		case stepIncrement:
			var cur int64
			if s.present {
				if len(s.value) != 8 {
					return s, false
				}
				cur = int64(binary.BigEndian.Uint64([]byte(s.value)))
			}
			s = state{true, string(tablet.EncodeCounter(cur + st.delta))}
		}
	}
	return s, true
}

func model() porcupine.Model {
	nm := porcupine.NondeterministicModel{
		Partition: func(h []porcupine.Operation) [][]porcupine.Operation {
			byRow := map[string][]porcupine.Operation{}
			for _, op := range h {
				r := op.Input.(input).row
				byRow[r] = append(byRow[r], op)
			}
			rows := make([]string, 0, len(byRow))
			for r := range byRow {
				rows = append(rows, r)
			}
			sort.Strings(rows)
			out := make([][]porcupine.Operation, 0, len(rows))
			for _, r := range rows {
				out = append(out, byRow[r])
			}
			return out
		},
		Init: func() []interface{} { return []interface{}{state{}} },
		Step: func(st, in, out interface{}) []interface{} {
			s, i, o := st.(state), in.(input), out.(output)
			if i.read {
				if o.present == s.present && o.value == s.value {
					return []interface{}{s}
				}
				return nil
			}
			next, ok := apply(s, i.steps)
			switch {
			case o.unknown && ok:
				return []interface{}{s, next}
			case o.unknown:
				return []interface{}{s}
			case ok:
				return []interface{}{next}
			}
			return nil
		},
		DescribeOperation: func(in, out interface{}) string {
			i, o := in.(input), out.(output)
			if i.read {
				if !o.present {
					return fmt.Sprintf("read %q -> <none>", i.row)
				}
				return fmt.Sprintf("read %q -> %s", i.row, describeValue(o.value))
			}
			var parts []string
			for _, s := range i.steps {
				switch s.kind {
				case stepSet:
					parts = append(parts, "set "+describeValue(s.value))
				case stepIncrement:
					parts = append(parts, fmt.Sprintf("incr %d", s.delta))
				case stepClear:
					parts = append(parts, "clear")
				}
			}
			res := "ok"
			if o.unknown {
				res = "outcome unknown"
			}
			return fmt.Sprintf("%s %q: %s", strings.Join(parts, ", "), i.row, res)
		},
		DescribeState: func(s interface{}) string { return s.(state).String() },
	}
	return nm.ToModel()
}

// Convert turns recorded operations on the column family:qualifier of one table
// into Porcupine's form.
func Convert(ops []client.Op, family, qualifier string) []porcupine.Operation {
	var out []porcupine.Operation
	for _, op := range ops {
		switch op.Kind {
		case client.KindRead:
			if op.Err != nil {
				continue
			}
			o := output{}
			for _, c := range op.Cells {
				if c.Key.Row != op.Row {
					// A read of one row returned another row's cell. No order of
					// writes explains that, so make the output one no state matches.
					o = output{present: true, value: fmt.Sprintf("<cell of row %q>", c.Key.Row)}
					break
				}
				if c.Key.Family == family && c.Key.Qualifier == qualifier {
					o = output{present: true, value: string(c.Value)}
					break
				}
			}
			out = append(out, porcupine.Operation{ClientId: op.Client, Input: input{row: op.Row, read: true},
				Call: op.Call, Output: o, Return: op.Return})
		case client.KindMutate:
			if op.Err != nil && op.Definite {
				continue
			}
			var steps []step
			for _, m := range op.Mutations {
				switch m.Op {
				case tablet.OpSet:
					if m.Family == family && m.Qualifier == qualifier {
						steps = append(steps, step{kind: stepSet, value: string(m.Value)})
					}
				case tablet.OpIncrement:
					if m.Family == family && m.Qualifier == qualifier {
						steps = append(steps, step{kind: stepIncrement, delta: m.Delta})
					}
				case tablet.OpDeleteColumn:
					if m.Family == family && m.Qualifier == qualifier {
						steps = append(steps, step{kind: stepClear})
					}
				case tablet.OpDeleteFamily:
					if m.Family == family {
						steps = append(steps, step{kind: stepClear})
					}
				case tablet.OpDeleteRow:
					steps = append(steps, step{kind: stepClear})
				}
			}
			if len(steps) == 0 {
				continue
			}
			pop := porcupine.Operation{ClientId: op.Client, Input: input{row: op.Row, steps: steps},
				Call: op.Call, Output: output{}, Return: op.Return}
			if op.Err != nil {
				pop.Output = output{unknown: true}
				pop.Return = math.MaxInt64
			}
			out = append(out, pop)
		}
	}
	return out
}

// Result is the outcome of checking a history.
type Result struct {
	// Ok is true if every row's history is linearizable. A row the checker ran
	// out of time on counts as Unknown, not as a violation.
	Ok bool
	// Rows, Operations and Unknown count what was checked.
	Rows, Operations, Unknown int
	// Violations names the rows whose histories are not linearizable, with the
	// operations on each in the order they were called.
	Violations []string

	model  porcupine.Model
	infos  map[string]porcupine.LinearizationInfo
	failed []string
}

// Check runs the checker on the operations of the column family:qualifier.
// timeout bounds the time spent on each row.
func Check(ops []client.Op, family, qualifier string, timeout time.Duration) Result {
	m := model()
	conv := Convert(ops, family, qualifier)
	res := Result{Ok: true, Operations: len(conv), model: m, infos: map[string]porcupine.LinearizationInfo{}}
	for _, part := range m.Partition(conv) {
		row := part[0].Input.(input).row
		res.Rows++
		single := m
		single.Partition = nil
		r, info := porcupine.CheckOperationsVerbose(single, part, timeout)
		switch r {
		case porcupine.Illegal:
			res.Ok = false
			res.infos[row] = info
			res.failed = append(res.failed, row)
			res.Violations = append(res.Violations, describeRow(row, part, m))
		case porcupine.Unknown:
			res.Unknown++
		}
	}
	return res
}

// describeRow explains a violation. Adding operations to a history can only add
// constraints, so if the operations called before some moment cannot be
// linearized, neither can the whole row. It finds the shortest prefix, by call
// time, that is already illegal and prints the operations at its end, which
// include the one that made the history impossible.
func describeRow(row string, part []porcupine.Operation, m porcupine.Model) string {
	sort.Slice(part, func(i, j int) bool { return part[i].Call < part[j].Call })
	single := m
	single.Partition = nil
	lo, hi := 1, len(part) // part[:hi] is illegal
	for lo < hi {
		mid := (lo + hi) / 2
		if porcupine.CheckOperations(single, part[:mid]) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	prefix := part[:hi]
	const tail = 14
	from := 0
	if len(prefix) > tail {
		from = len(prefix) - tail
	}
	var b strings.Builder
	fmt.Fprintf(&b, "row %q is not linearizable: the first %d of its %d operations already cannot be ordered; the last %d of those are\n", row, hi, len(part), len(prefix)-from)
	for _, op := range prefix[from:] {
		ret := fmt.Sprintf("%d", op.Return)
		if op.Return == math.MaxInt64 {
			ret = "never"
		}
		fmt.Fprintf(&b, "  client %d [%d, %s] %s\n", op.ClientId, op.Call, ret, m.DescribeOperation(op.Input, op.Output))
	}
	return b.String()
}

// WriteHTML writes Porcupine's visualization of the first violating row to path.
// It does nothing if there was no violation.
func (r Result) WriteHTML(path string) error {
	if len(r.failed) == 0 {
		return nil
	}
	return porcupine.VisualizePath(r.model, r.infos[r.failed[0]], path)
}
