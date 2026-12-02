package master

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"google.golang.org/protobuf/proto"

	"github.com/tusharshrivastava62/bigtable-go/internal/lockservice"
	"github.com/tusharshrivastava62/bigtable-go/internal/metadata"
	pb "github.com/tusharshrivastava62/bigtable-go/internal/proto"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
)

// ErrTableExists is returned when creating a table that already exists.
var ErrTableExists = errors.New("master: table already exists")

// ErrNoSuchTable is returned for a table the master does not know.
var ErrNoSuchTable = errors.New("master: no such table")

// CreateTable declares a table and its first tablets (Section 5.2: the master
// handles schema changes such as table and column family creation). Its column
// families are written to the lock service, where tablet servers read them;
// each tablet gets a METADATA row and a server.
func (m *Master) CreateTable(ctx context.Context, req *pb.CreateTableRequest) error {
	if err := metadata.ValidateTableName(req.Table); err != nil {
		return err
	}
	splits := append([]string(nil), req.SplitRows...)
	sort.Strings(splits)
	for i, s := range splits {
		if s == "" || (i > 0 && splits[i-1] == s) {
			return fmt.Errorf("master: split rows must be non-empty and distinct")
		}
	}

	m.opMu.Lock()
	defer m.opMu.Unlock()
	if err := m.guard(); err != nil {
		return err
	}
	raw, err := proto.Marshal(&pb.TableSchema{Families: req.Families})
	if err != nil {
		return err
	}
	if _, err := m.cfg.Lock.Put(ctx, metadata.TablesDir+"/"+req.Table, raw, lockservice.PutOptions{MustNotExist: true}); err != nil {
		if errors.Is(err, lockservice.ErrVersionMismatch) {
			return fmt.Errorf("%w: %q", ErrTableExists, req.Table)
		}
		return err
	}

	start := ""
	for _, end := range append(splits, "") {
		d := metadata.Descriptor{Table: req.Table, Start: start, End: end, NextFile: 1}
		_, err := m.client.Mutate(ctx, metadata.MetadataTable, d.Key(), []tablet.Mutation{
			tablet.Set(metadata.FamilyTablet, metadata.QualMeta, d.EncodeMeta()),
		})
		if err != nil {
			return fmt.Errorf("master: recording tablet [%q,%q) of %q: %w", start, end, req.Table, err)
		}
		m.tablets[tabletKey{req.Table, end}] = &tabletState{desc: d}
		m.Stats.TabletsCreated.Add(1)
		start = end
	}
	return m.assignUnassigned(ctx)
}

// DeleteTable removes a table: its tablets are unloaded, its METADATA rows and
// schema deleted. Its SSTables are no longer referenced by anything, so garbage
// collection removes them.
func (m *Master) DeleteTable(ctx context.Context, table string) error {
	m.opMu.Lock()
	defer m.opMu.Unlock()
	if err := m.guard(); err != nil {
		return err
	}
	var victims []*tabletState
	for _, t := range m.tablets {
		if t.desc.Table == table {
			victims = append(victims, t)
		}
	}
	if _, err := m.cfg.Lock.Get(ctx, metadata.TablesDir+"/"+table); errors.Is(err, lockservice.ErrNotFound) && len(victims) == 0 {
		return fmt.Errorf("%w: %q", ErrNoSuchTable, table)
	}
	for _, t := range victims {
		if s := m.servers[t.server]; s != nil {
			if tc, err := m.admin(s.addr); err == nil {
				tc.TabletUnassign(ctx, &pb.TabletUnassignRequest{
					Range:       &pb.TabletRange{Table: t.desc.Table, StartRow: t.desc.Start, EndRow: t.desc.End},
					MasterToken: m.token.Load(),
				})
			}
		}
		if _, err := m.client.Mutate(ctx, metadata.MetadataTable, t.desc.Key(), []tablet.Mutation{tablet.DeleteRow()}); err != nil {
			return fmt.Errorf("master: deleting a tablet's row: %w", err)
		}
		delete(m.tablets, t.key())
	}
	if err := m.cfg.Lock.Delete(ctx, metadata.TablesDir+"/"+table, lockservice.DeleteOptions{}); err != nil && !errors.Is(err, lockservice.ErrNotFound) {
		return err
	}
	return nil
}

// MoveTablet moves a tablet to another server the way Section 6 describes for a
// graceful migration: the old server compacts, stops serving and compacts again,
// so the new one needs no commit log.
func (m *Master) MoveTablet(ctx context.Context, table, start, end, toServer string) error {
	m.opMu.Lock()
	defer m.opMu.Unlock()
	return m.moveLocked(ctx, table, start, end, toServer)
}

func (m *Master) moveLocked(ctx context.Context, table, start, end, toServer string) error {
	if err := m.guard(); err != nil {
		return err
	}
	t := m.tablets[tabletKey{table, end}]
	dst := m.servers[toServer]
	if t == nil || t.desc.Start != start {
		return fmt.Errorf("master: no tablet %q [%q,%q)", table, start, end)
	}
	if dst == nil {
		return fmt.Errorf("master: no live server %q", toServer)
	}
	if t.server == toServer {
		return nil
	}
	if src := m.servers[t.server]; src != nil {
		tc, err := m.admin(src.addr)
		if err != nil {
			return err
		}
		_, err = tc.TabletUnassign(ctx, &pb.TabletUnassignRequest{
			Range:       &pb.TabletRange{Table: table, StartRow: start, EndRow: end},
			MasterToken: m.token.Load(),
		})
		if err != nil {
			return fmt.Errorf("master: unloading the tablet from %s: %w", src.id, err)
		}
	}
	t.server = ""
	if err := m.assignRPC(ctx, dst, t.desc); err != nil {
		return fmt.Errorf("master: loading the tablet on %s: %w", dst.id, err)
	}
	t.server = dst.id
	t.desc.Server = dst.addr
	m.Stats.Moves.Add(1)
	return m.recordLocation(ctx, t.desc, dst.addr)
}

// ---- balancing ----------------------------------------------------------------------

// balanceLoop evens out the number of ordinary tablets per server. Section 5.2
// says the master balances load; this does the simplest useful thing, counting
// tablets, one move at a time.
func (m *Master) balanceLoop(ctx context.Context) {
	t := newTicker(m.cfg.BalanceInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		m.opMu.Lock()
		if ctx.Err() == nil {
			m.balanceOnce(ctx)
		}
		m.opMu.Unlock()
	}
}

func (m *Master) balanceOnce(ctx context.Context) bool {
	counts := map[string][]*tabletState{}
	for id := range m.servers {
		counts[id] = nil
	}
	for _, t := range m.tablets {
		if t.server == "" {
			return false // let assignment finish first
		}
		if t.desc.Table != metadata.MetadataTable {
			counts[t.server] = append(counts[t.server], t)
		}
	}
	var most, least string
	for _, s := range m.sortedServers() {
		if most == "" || len(counts[s.id]) > len(counts[most]) {
			most = s.id
		}
		if least == "" || len(counts[s.id]) < len(counts[least]) {
			least = s.id
		}
	}
	if most == "" || len(counts[most])-len(counts[least]) < 2 {
		return false
	}
	ts := counts[most]
	sort.Slice(ts, func(i, j int) bool {
		return ts[i].desc.Table+"\x00"+ts[i].desc.Start < ts[j].desc.Table+"\x00"+ts[j].desc.Start
	})
	pick := ts[len(ts)-1]
	return m.moveLocked(ctx, pick.desc.Table, pick.desc.Start, pick.desc.End, least) == nil
}

// Balance runs one balancing step and reports whether it moved a tablet.
func (m *Master) Balance(ctx context.Context) bool {
	m.opMu.Lock()
	defer m.opMu.Unlock()
	return m.balanceOnce(ctx)
}
