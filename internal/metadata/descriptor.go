package metadata

import (
	"errors"
	"fmt"
	"sort"

	"google.golang.org/protobuf/proto"

	pb "github.com/tusharshrivastava62/bigtable-go/internal/proto"
)

// Descriptor is one METADATA row: where a tablet's rows start and end, which
// SSTables make it up, how far its commit log has been flushed, and which
// server it is assigned to (Section 5.1 and 5.3).
type Descriptor struct {
	Table      string
	Start, End string // End == "" means the end of the table
	Server     string // empty if unassigned
	SSTables   []string
	// Redo lists the commit logs that may hold data for the tablet not yet in
	// an SSTable, with the sequence number up to which each is flushed.
	Redo     map[string]uint64
	NextFile uint64
}

// Key returns the descriptor's METADATA row key.
func (d Descriptor) Key() string { return RowKey(d.Table, d.End) }

// Proto converts the tablet description to its wire form.
func (d Descriptor) Proto() *pb.TabletMetadata {
	m := &pb.TabletMetadata{
		Range:    &pb.TabletRange{Table: d.Table, StartRow: d.Start, EndRow: d.End},
		Sstables: d.SSTables,
		NextFile: d.NextFile,
	}
	logs := make([]string, 0, len(d.Redo))
	for dir := range d.Redo {
		logs = append(logs, dir)
	}
	sort.Strings(logs)
	for _, dir := range logs {
		m.RedoPoints = append(m.RedoPoints, &pb.CommitLogPointer{LogFile: dir, RedoSequence: d.Redo[dir]})
	}
	return m
}

// EncodeMeta serializes the tablet description stored in the tablet:meta cell.
func (d Descriptor) EncodeMeta() []byte {
	b, err := proto.Marshal(d.Proto())
	if err != nil {
		panic(err) // a message built from strings and integers cannot fail
	}
	return b
}

// FromProto is the inverse of Proto.
func FromProto(m *pb.TabletMetadata) Descriptor {
	d := Descriptor{SSTables: m.GetSstables(), NextFile: m.GetNextFile()}
	if r := m.GetRange(); r != nil {
		d.Table, d.Start, d.End = r.Table, r.StartRow, r.EndRow
	}
	if len(m.GetRedoPoints()) > 0 {
		d.Redo = make(map[string]uint64, len(m.RedoPoints))
		for _, p := range m.RedoPoints {
			d.Redo[p.LogFile] = p.RedoSequence
		}
	}
	return d
}

// Row is a METADATA row as read from a tablet server: its key and the latest
// value of each column, keyed "family:qualifier".
type Row struct {
	Key     string
	Columns map[string][]byte
}

// Column names a column in Row.Columns.
func Column(family, qualifier string) string { return family + ":" + qualifier }

// ErrNoDescriptor is returned for a row without a tablet description.
var ErrNoDescriptor = errors.New("metadata: row has no tablet description")

// ParseRow reads a descriptor from a METADATA row and checks that it agrees
// with the row's key.
func ParseRow(r Row) (Descriptor, error) {
	raw, ok := r.Columns[Column(FamilyTablet, QualMeta)]
	if !ok {
		return Descriptor{}, ErrNoDescriptor
	}
	var m pb.TabletMetadata
	if err := proto.Unmarshal(raw, &m); err != nil {
		return Descriptor{}, fmt.Errorf("metadata: bad tablet description: %w", err)
	}
	d := FromProto(&m)
	table, end, err := ParseRowKey(r.Key)
	if err != nil {
		return Descriptor{}, err
	}
	if table != d.Table || end != d.End {
		return Descriptor{}, fmt.Errorf("metadata: row %q describes tablet %q ending at %q", r.Key, d.Table, d.End)
	}
	d.Server = string(r.Columns[Column(FamilyLoc, QualServer)])
	return d, nil
}
