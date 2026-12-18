// Package client is the Bigtable client library (Section 5.1). It finds the
// tablet server for a row through the three-level location hierarchy, caches
// what it learns, and sends reads and writes straight to that server: the master
// is never involved, so it stays lightly loaded.
//
// A cached location can go stale when a tablet moves. The client discovers this
// when the server it asked says it does not serve the row (or cannot be
// reached), then evicts the entry and looks the tablet up again, walking down
// from the highest level that went stale.
package client

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/tusharshrivastava62/bigtable-go/internal/cell"
	"github.com/tusharshrivastava62/bigtable-go/internal/lockservice"
	"github.com/tusharshrivastava62/bigtable-go/internal/metadata"
	pb "github.com/tusharshrivastava62/bigtable-go/internal/proto"
	"github.com/tusharshrivastava62/bigtable-go/internal/tablet"
	"github.com/tusharshrivastava62/bigtable-go/internal/wire"
)

var nextHistID atomic.Int64

// ErrMaybeApplied is returned when a mutation that is not safe to repeat failed
// in a way that leaves it unknown whether the server applied it. With request IDs
// (the default) every mutation is safe to repeat and this is never returned; with
// NoDedup, the client does not retry such a mutation on its own.
var ErrMaybeApplied = errors.New("client: the mutation may or may not have been applied")

// Options configures a Client.
type Options struct {
	// MaxAttempts bounds how many times one operation is tried. Default 10.
	MaxAttempts int
	// AttemptTimeout bounds one RPC. Default 5s.
	AttemptTimeout time.Duration
	// Prefetch is how many METADATA rows one lookup reads. Default 8.
	Prefetch int
	// NoDedup turns off request IDs. By default each mutation carries an ID that
	// the tablet records atomically with the write, so a retry after an ambiguous
	// failure (the response was lost, the server died after logging the write) is
	// applied at most once, and the client can retry freely. Without IDs a retried
	// blind write can be applied twice, which a linearizable history cannot
	// explain: a value can reappear after another client overwrote it. Turning
	// them off saves a cell per write, as the paper's Bigtable does, and the
	// client then retries only what is provably safe.
	NoDedup bool
	// History, if set, records every operation for the linearizability checker.
	History *History
	// DialOptions are added to every connection the client opens to a tablet
	// server. Fault injection uses them to install interceptors.
	DialOptions []grpc.DialOption
}

// Client reads and writes tables.
type Client struct {
	lock lockservice.Store
	loc  *metadata.Locator
	opts Options

	id  string // names this client in request IDs
	hid int    // names it in a History
	seq atomic.Uint64

	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

// New returns a Client that finds the root tablet through lock.
func New(lock lockservice.Store, opts Options) *Client {
	if opts.MaxAttempts <= 0 {
		opts.MaxAttempts = 10
	}
	if opts.AttemptTimeout <= 0 {
		opts.AttemptTimeout = 5 * time.Second
	}
	var raw [8]byte
	rand.Read(raw[:])
	c := &Client{lock: lock, opts: opts, conns: map[string]*grpc.ClientConn{}, id: hex.EncodeToString(raw[:]),
		hid: int(nextHistID.Add(1) - 1)}
	c.loc = metadata.NewLocator(lock, (*metaSource)(c))
	if opts.Prefetch > 0 {
		c.loc.Prefetch = opts.Prefetch
	}
	return c
}

// Locator exposes the location cache's statistics.
func (c *Client) Locator() *metadata.Locator { return c.loc }

// Close closes the connections to tablet servers.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var first error
	for addr, conn := range c.conns {
		if err := conn.Close(); err != nil && first == nil {
			first = err
		}
		delete(c.conns, addr)
	}
	return first
}

func (c *Client) tabletClient(addr string) (pb.TabletServerClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	conn, ok := c.conns[addr]
	if !ok {
		var err error
		// TLS skipped for benchmarking; use credentials.NewTLS in production.
		conn, err = grpc.NewClient(addr, append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, c.opts.DialOptions...)...)
		if err != nil {
			return nil, err
		}
		c.conns[addr] = conn
	}
	return pb.NewTabletServerClient(conn), nil
}

// ---- METADATA access for the locator ----------------------------------------------

type metaSource Client

func (m *metaSource) Rows(ctx context.Context, server, start string, limit int) ([]metadata.Row, error) {
	c := (*Client)(m)
	tc, err := c.tabletClient(server)
	if err != nil {
		return nil, err
	}
	actx, cancel := context.WithTimeout(ctx, c.opts.AttemptTimeout)
	defer cancel()
	stream, err := tc.ScanRange(actx, &pb.ScanRangeRequest{
		Table: metadata.MetadataTable, StartRow: start, RowLimit: int64(limit),
		Options: &pb.ReadOptions{}, ClampToTablet: true,
	})
	if err != nil {
		return nil, mapMetaErr(err)
	}
	var rows []metadata.Row
	for {
		resp, err := stream.Recv()
		if err != nil {
			if errors.Is(err, errEOF) || status.Code(err) == codes.OK {
				return rows, nil
			}
			return nil, mapMetaErr(err)
		}
		for _, pc := range resp.Cells {
			if len(rows) == 0 || rows[len(rows)-1].Key != pc.Row {
				rows = append(rows, metadata.Row{Key: pc.Row, Columns: map[string][]byte{}})
			}
			rows[len(rows)-1].Columns[metadata.Column(pc.Family, pc.Qualifier)] = pc.Value
		}
	}
}

func mapMetaErr(err error) error {
	if wire.IsWrongTablet(err) {
		return metadata.ErrStale
	}
	return wire.FromStatus(err)
}

// ---- operations ---------------------------------------------------------------------

func backoff(attempt int) time.Duration {
	d := time.Duration(attempt+1) * 10 * time.Millisecond
	if d > 200*time.Millisecond {
		d = 200 * time.Millisecond
	}
	return d
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// withTablet runs fn against the server of the tablet holding row, relocating
// and retrying when the location turns out to be stale.
//
// A failure that proves the request did not run (the server does not serve the
// tablet) is always retried. A failure that leaves that unknown (the connection
// dropped, the attempt timed out) is retried only when repeating the request is
// harmless; otherwise it is reported as ErrMaybeApplied.
func (c *Client) withTablet(ctx context.Context, table, row string, repeatable bool, fn func(ctx context.Context, tc pb.TabletServerClient) error) error {
	var last error
	for attempt := 0; attempt < c.opts.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		entry, err := c.loc.Locate(ctx, table, row)
		if err != nil {
			if errors.Is(err, metadata.ErrNoSuchTable) {
				return err
			}
			last = err
			if err := sleep(ctx, backoff(attempt)); err != nil {
				return err
			}
			continue
		}
		tc, err := c.tabletClient(entry.Server)
		if err != nil {
			return err
		}
		actx, cancel := context.WithTimeout(ctx, c.opts.AttemptTimeout)
		err = fn(actx, tc)
		cancel()
		switch {
		case err == nil:
			return nil
		case wire.IsWrongTablet(err):
			c.loc.Invalidate(entry)
			last = err
			// Nothing ran, so this is always safe to repeat. The first retry is
			// immediate, since a stale cache entry is the usual cause. If METADATA
			// still names the old server, as it can while a tablet is being split
			// or moved, asking again at once gets the same answer; wait for it.
			if attempt > 0 {
				if err := sleep(ctx, backoff(attempt-1)); err != nil {
					return err
				}
			}
			continue
		case isUnavailable(err) || errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded:
			if ctx.Err() != nil {
				return ctx.Err()
			}
			c.loc.Invalidate(entry)
			last = err
			if !repeatable {
				return fmt.Errorf("%w: %v", ErrMaybeApplied, err)
			}
			if err := sleep(ctx, backoff(attempt)); err != nil {
				return err
			}
			continue
		default:
			return wire.FromStatus(err)
		}
	}
	return fmt.Errorf("client: gave up after %d attempts: %w", c.opts.MaxAttempts, wire.FromStatus(last))
}

func isUnavailable(err error) bool { return status.Code(err) == codes.Unavailable }

// Read returns the live cells of one row, ordered by column and then newest
// version first.
func (c *Client) Read(ctx context.Context, table, row string, opts tablet.ReadOptions) ([]cell.Cell, error) {
	var call int64
	if h := c.opts.History; h != nil {
		call = h.now()
	}
	out, err := c.read(ctx, table, row, opts)
	if h := c.opts.History; h != nil {
		h.add(Op{Client: c.histID(), Kind: KindRead, Table: table, Row: row, Cells: out, Call: call, Return: h.now(), Err: err})
	}
	return out, err
}

func (c *Client) read(ctx context.Context, table, row string, opts tablet.ReadOptions) ([]cell.Cell, error) {
	var out []cell.Cell
	err := c.withTablet(ctx, table, row, true, func(ctx context.Context, tc pb.TabletServerClient) error {
		resp, err := tc.Read(ctx, &pb.ReadRequest{Table: table, Row: row, Options: wire.ReadOptionsToProto(opts)})
		if err != nil {
			return err
		}
		out = out[:0]
		for _, pc := range resp.Cells {
			out = append(out, wire.CellFromProto(pc))
		}
		return nil
	})
	return out, err
}

// repeatable reports whether applying the mutations twice is harmless: counters
// are the one operation that is not.
func repeatable(muts []tablet.Mutation) bool {
	for _, m := range muts {
		if m.Op == tablet.OpIncrement {
			return false
		}
	}
	return true
}

// Mutate applies a set of operations to one row atomically (Section 3). It
// returns the commit timestamp.
func (c *Client) Mutate(ctx context.Context, table, row string, muts []tablet.Mutation) (int64, error) {
	var call int64
	if h := c.opts.History; h != nil {
		call = h.now()
	}
	ts, err := c.mutate(ctx, table, row, muts)
	if h := c.opts.History; h != nil {
		h.add(Op{Client: c.histID(), Kind: KindMutate, Table: table, Row: row, Mutations: muts,
			Call: call, Return: h.now(), Err: err, Definite: err != nil && definiteFailure(err)})
	}
	return ts, err
}

// definiteFailure reports whether a failed mutation certainly changed nothing: it
// was rejected before any server wrote it. Anything else (a timeout, a dropped
// connection, giving up after retries) leaves open that it was applied.
func definiteFailure(err error) bool {
	return errors.Is(err, tablet.ErrUnknownFamily) || errors.Is(err, tablet.ErrEmptyMutation) ||
		errors.Is(err, tablet.ErrNotCounter) || errors.Is(err, metadata.ErrNoSuchTable)
}

// histID gives each client a small integer for the history.
func (c *Client) histID() int { return c.hid }

// MutateIf applies muts only if every check holds (Section 3: single-row
// transactions). It reports whether they were applied. A check compares a
// column's newest timestamp, so a read-modify-write is: read the cell, compute
// the new value, MutateIf with a check on the timestamp read, and start again
// if it was not applied. The call is retried like Mutate; a retry of a request
// that was applied reports applied.
func (c *Client) MutateIf(ctx context.Context, table, row string, checks []tablet.Check, muts []tablet.Mutation) (ts int64, applied bool, err error) {
	return c.mutateChecked(ctx, table, row, checks, muts)
}

func (c *Client) mutate(ctx context.Context, table, row string, muts []tablet.Mutation) (int64, error) {
	ts, _, err := c.mutateChecked(ctx, table, row, nil, muts)
	return ts, err
}

func (c *Client) mutateChecked(ctx context.Context, table, row string, checks []tablet.Check, muts []tablet.Mutation) (int64, bool, error) {
	req := &pb.MutateRequest{Table: table, Row: row}
	for _, k := range checks {
		req.Checks = append(req.Checks, &pb.Check{Family: k.Family, Qualifier: k.Qualifier, TimestampMicros: k.Timestamp})
	}
	for _, m := range muts {
		pm, err := wire.MutationToProto(m)
		if err != nil {
			return 0, false, err
		}
		req.Mutations = append(req.Mutations, pm)
	}
	// With an ID the tablet applies the mutation at most once however often it is
	// sent, so it is always safe to retry.
	safe := repeatable(muts)
	if !c.opts.NoDedup {
		req.RequestId = fmt.Sprintf("%s-%d", c.id, c.seq.Add(1))
		safe = true
	}
	var ts int64
	applied := true
	err := c.withTablet(ctx, table, row, safe, func(ctx context.Context, tc pb.TabletServerClient) error {
		resp, err := tc.Mutate(ctx, req)
		if err != nil {
			return err
		}
		ts, applied = resp.CommitTimestampMicros, resp.Applied
		return nil
	})
	return ts, applied, err
}

// Scan calls fn for each live cell in rows [startRow, endRow) of table, in key
// order, until fn returns false or rowLimit rows (if non-zero) have been
// delivered. An empty endRow means the end of the table. The scan moves from
// tablet to tablet, relocating as needed. Cells arrive a whole row at a time: if
// a server fails partway through, the scan resumes after the last row it
// delivered completely, so no row is delivered twice or in two pieces.
func (c *Client) Scan(ctx context.Context, table, startRow, endRow string, opts tablet.ReadOptions, rowLimit int64, fn func(cell.Cell) bool) error {
	cur := startRow
	delivered := int64(0)
	for {
		if endRow != "" && cur >= endRow {
			return nil
		}
		var end string
		stopped := false
		var scanErr error
		for attempt := 0; ; attempt++ {
			if attempt >= c.opts.MaxAttempts {
				return fmt.Errorf("client: scan of %q gave up after %d attempts: %w", table, attempt, wire.FromStatus(scanErr))
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			entry, err := c.loc.Locate(ctx, table, cur)
			if err != nil {
				if errors.Is(err, metadata.ErrNoSuchTable) {
					return err
				}
				scanErr = err
				if err := sleep(ctx, backoff(attempt)); err != nil {
					return err
				}
				continue
			}
			end = endRow
			if entry.End != "" && (end == "" || entry.End < end) {
				end = entry.End
			}
			remaining := int64(0)
			if rowLimit > 0 {
				remaining = rowLimit - delivered
			}
			err = c.scanTablet(ctx, entry, table, cur, end, opts, remaining, func(row []cell.Cell) bool {
				for _, cl := range row {
					if !fn(cl) {
						stopped = true
						return false
					}
				}
				delivered++
				cur = row[0].Key.Row + "\x00"
				if rowLimit > 0 && delivered >= rowLimit {
					stopped = true
					return false
				}
				return true
			})
			if stopped {
				return nil
			}
			if err == nil {
				break
			}
			scanErr = err
			if wire.IsWrongTablet(err) {
				c.loc.Invalidate(entry)
				continue
			}
			if isUnavailable(err) || status.Code(err) == codes.DeadlineExceeded {
				c.loc.Invalidate(entry)
				if err := sleep(ctx, backoff(attempt)); err != nil {
					return err
				}
				continue
			}
			return wire.FromStatus(err)
		}
		// Everything below end has been delivered; an empty end is the end of
		// the table.
		if end == "" {
			return nil
		}
		cur = end
	}
}

// scanTablet streams [start, end) from one tablet, handing emit each complete
// row. It stops early if emit returns false.
func (c *Client) scanTablet(ctx context.Context, entry metadata.Entry, table, start, end string, opts tablet.ReadOptions, rowLimit int64, emit func(row []cell.Cell) bool) error {
	tc, err := c.tabletClient(entry.Server)
	if err != nil {
		return err
	}
	actx, cancel := context.WithTimeout(ctx, c.opts.AttemptTimeout)
	defer cancel()
	stream, err := tc.ScanRange(actx, &pb.ScanRangeRequest{
		Table: table, StartRow: start, EndRow: end, Options: wire.ReadOptionsToProto(opts), RowLimit: rowLimit,
	})
	if err != nil {
		return err
	}
	var row []cell.Cell
	for {
		resp, err := stream.Recv()
		if err != nil {
			if errors.Is(err, errEOF) {
				if len(row) > 0 && !emit(row) {
					return nil
				}
				return nil
			}
			return err // a partial row in `row` is dropped; the scan resumes at its start
		}
		for _, pc := range resp.Cells {
			cl := wire.CellFromProto(pc)
			if len(row) > 0 && cl.Key.Row != row[0].Key.Row {
				if !emit(row) {
					return nil
				}
				row = nil
			}
			row = append(row, cl)
		}
	}
}
