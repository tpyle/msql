package cluster

import (
	"context"
	"database/sql/driver"
	"io"
	"time"

	"github.com/hashicorp/raft"

	"github.com/tpyle/msql/internal/command"
	"github.com/tpyle/msql/internal/store"
)

// Rows iterates over a result set.
type Rows interface {
	// Columns returns the column names.
	Columns() []string
	// DeclTypes returns the declared type of each column, empty for
	// expressions.
	DeclTypes() []string
	// Next copies the next row into dest and returns io.EOF after the last.
	Next(dest []any) error
	// Close releases the result set.
	Close() error
}

// ColumnScanner is implemented by result sets that can store a column
// directly into a destination of the caller's choice, which is cheaper than
// producing an intermediate value for every column with Next. A result set
// is read either with Next or with NextRow and ScanColumn, never both.
type ColumnScanner interface {
	// CanScan reports whether NextRow and ScanColumn may be used.
	CanScan() bool
	// NextRow advances to the next row and returns io.EOF after the last.
	NextRow() error
	// ScanColumn stores the column at index of the current row in the
	// value dest points to, converting it as database/sql would.
	ScanColumn(scanCtx driver.ScanContext, index int, dest any) error
}

// bufferedRows iterates over a result set held in memory.
type bufferedRows struct {
	rows *command.Rows
	pos  int
}

func newBufferedRows(r *command.Rows) Rows {
	if r == nil {
		r = &command.Rows{}
	}
	return &bufferedRows{rows: r}
}

func (b *bufferedRows) Columns() []string   { return b.rows.Columns }
func (b *bufferedRows) DeclTypes() []string { return b.rows.DeclTypes }
func (b *bufferedRows) Close() error        { return nil }
func (b *bufferedRows) Next(dest []any) error {
	if b.pos >= len(b.rows.Data) {
		return io.EOF
	}
	for i, v := range b.rows.Data[b.pos] {
		dest[i] = v.Any()
	}
	b.pos++
	return nil
}

// forLeader repeatedly invokes attempt with the current leader until it
// stops asking for a retry. local is true when this node is the leader,
// otherwise addr is the leader's address. Between attempts, and while no
// leader is known, it backs off until ctx is done.
func (c *Cluster) forLeader(ctx context.Context, attempt func(local bool, addr string) (retry bool, err error)) error {
	backoff := 5 * time.Millisecond
	for {
		if c.closed.Load() {
			return errClosed
		}
		switch state := c.raft.State(); state {
		case raft.Shutdown:
			return command.Errorf(command.ErrNoLeader, "node is no longer part of the cluster")
		case raft.Leader:
			if retry, err := attempt(true, ""); !retry {
				return err
			}
		default:
			if addr, _ := c.raft.LeaderWithID(); addr != "" && string(addr) != c.trans.Addr() {
				if retry, err := attempt(false, string(addr)); !retry {
					return err
				}
			}
		}
		select {
		case <-ctx.Done():
			if _, addr := c.Leader(); addr != "" {
				return command.Errorf(command.ErrTimeout, "request to the leader did not complete: %v", ctx.Err())
			}
			return command.Errorf(command.ErrNoLeader, "none was elected before the deadline (%v)", ctx.Err())
		case <-c.ctx.Done():
			return errClosed
		case <-time.After(backoff):
		}
		if backoff < 100*time.Millisecond {
			backoff *= 2
		}
	}
}

func isNotLeader(e *command.Error) bool { return e != nil && e.Kind == command.ErrNotLeader }

// route delivers a request to the leader, wherever it is, and returns its
// reply. idempotent states whether the request may be sent again after a
// failure that leaves its outcome unknown.
func (c *Cluster) route(ctx context.Context, req *request, idempotent bool) (*reply, error) {
	ctx, cancel := c.opContext(ctx)
	defer cancel()
	var out *reply
	err := c.forLeader(ctx, func(local bool, addr string) (bool, error) {
		var rep *reply
		if local {
			rep = c.serve(ctx, req)
		} else {
			var sent bool
			var err error
			rep, sent, err = c.callAddr(ctx, addr, req)
			if err != nil {
				if sent && !idempotent {
					return false, command.Errorf(command.ErrResultUnknown,
						"connection to the leader failed while the write was in flight; it may or may not have been applied: %v", err)
				}
				return true, nil
			}
		}
		if isNotLeader(rep.Err) {
			return true, nil
		}
		out = rep
		return false, nil
	})
	if err != nil {
		return nil, err
	}
	if out.Err != nil {
		return nil, out.Err
	}
	return out, nil
}

// opContext bounds an operation by the apply timeout when the caller did
// not set a deadline.
func (c *Cluster) opContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, c.cfg.ApplyTimeout)
}

// serve executes a non-transactional request on this node, which must be
// the leader. Other nodes answer with an ErrNotLeader reply.
func (c *Cluster) serve(ctx context.Context, req *request) *reply {
	if req.Op == opIdentify {
		return &reply{ClusterID: c.ClusterID()}
	}
	if c.raft.State() != raft.Leader {
		return &reply{Err: c.notLeader()}
	}
	switch req.Op {
	case opExecute:
		return c.leaderExecute(ctx, req.Batch)
	case opQuery:
		return c.leaderQuery(ctx, req.Stmt)
	case opJoin:
		if req.ClusterID != c.ClusterID() {
			// A node that asked for the identity first presents it here.
			// One that does not has state from somewhere else.
			return &reply{Err: errWrongCluster}
		}
		return c.leaderJoin(req.ID, req.Addr, req.Voter)
	case opRemove:
		return c.leaderRemove(req.ID)
	case opTransfer:
		return c.leaderTransfer(req.ID)
	default:
		return &reply{Err: command.Errorf(command.ErrInternal, "unknown request type %d", req.Op)}
	}
}

func (c *Cluster) notLeader() *command.Error {
	_, addr := c.Leader()
	return &command.Error{Kind: command.ErrNotLeader, Msg: "node is not the leader", Leader: addr}
}

// leaderExecute proposes a batch to Raft and waits for it to be applied.
func (c *Cluster) leaderExecute(ctx context.Context, batch *command.Batch) *reply {
	if batch == nil {
		return &reply{Err: command.Errorf(command.ErrInternal, "missing batch")}
	}
	for _, stmt := range batch.Statements {
		if err := store.Check(stmt.SQL); err != nil {
			return &reply{Err: err}
		}
	}
	data, err := command.EncodeBatch(batch)
	if err != nil {
		return errReply(err)
	}
	if err := c.writeLock.Acquire(ctx, 1); err != nil {
		return &reply{Err: command.Errorf(command.ErrTimeout, "timed out waiting for a running transaction: %v", err)}
	}
	defer c.writeLock.Release(1)
	return c.propose(data)
}

// propose appends an encoded batch to the Raft log and returns the outcome
// of applying it. The caller holds the write lock.
func (c *Cluster) propose(data []byte) *reply {
	f := c.raft.Apply(data, c.cfg.ApplyTimeout)
	if err := f.Error(); err != nil {
		_, addr := c.Leader()
		return &reply{Err: mapRaftErr(err, addr)}
	}
	resp, ok := f.Response().(*command.Response)
	if !ok {
		return &reply{Err: command.Errorf(command.ErrInternal, "unexpected state machine response %T", f.Response())}
	}
	if resp.Err != nil {
		return &reply{Err: resp.Err, Index: resp.Index}
	}
	return &reply{Resp: resp, Index: resp.Index}
}

// leaderReadCheck confirms that this node is still the leader and that its
// database reflects every write acknowledged so far, which makes a
// following local read linearizable.
func (c *Cluster) leaderReadCheck() *command.Error {
	term := c.raft.CurrentTerm()
	if c.barrierTerm.Load() != term {
		// A new leader may still be applying entries of earlier terms.
		if err := c.raft.Barrier(c.cfg.ApplyTimeout).Error(); err != nil {
			return readErr(mapRaftErr(err, ""))
		}
		c.barrierTerm.Store(term)
	}
	if err := c.raft.VerifyLeader().Error(); err != nil {
		return readErr(mapRaftErr(err, ""))
	}
	return nil
}

// readErr adjusts a mapped Raft error for reads, which have no side effects
// and can always be retried on the new leader.
func readErr(e *command.Error) *command.Error {
	if e != nil && e.Kind == command.ErrResultUnknown {
		return &command.Error{Kind: command.ErrNotLeader, Msg: "node is not the leader"}
	}
	return e
}

// leaderQuery serves a linearizable read for another node. Statements that
// would write are rejected with the engine's read-only error.
func (c *Cluster) leaderQuery(ctx context.Context, stmt command.Statement) *reply {
	if err := c.leaderReadCheck(); err != nil {
		return &reply{Err: err}
	}
	rows, err := c.store.Query(ctx, stmt)
	if err != nil {
		return errReply(err)
	}
	buf, err := rows.Buffer()
	if err != nil {
		return errReply(err)
	}
	return &reply{Rows: buf}
}

// Execute applies a batch atomically on every node. It returns once the
// batch is committed and applied on the leader. A following local read on
// this node still observes it, because local reads wait for the writes
// acknowledged on this node (see noteWrite).
func (c *Cluster) Execute(ctx context.Context, batch *command.Batch) (*command.Response, error) {
	rep, err := c.route(ctx, &request{Op: opExecute, Batch: batch}, false)
	if err != nil {
		return nil, err
	}
	c.noteWrite(rep.Index)
	return rep.Resp, nil
}

// noteWrite records that a write at the given log index was acknowledged
// to a caller on this node. A follower applies a committed entry only when
// the leader's next message tells it about the commit, which can take
// several tens of milliseconds when no other write follows. Waiting for
// that in the write path would add the delay to every write. Instead the
// reads that need the write deal with it: a query is served by the leader
// while this node is behind (freshRead), and a read-only transaction waits
// (awaitWrites).
func (c *Cluster) noteWrite(index uint64) {
	for {
		cur := c.writeIndex.Load()
		if index <= cur || c.writeIndex.CompareAndSwap(cur, index) {
			return
		}
	}
}

// pendingWrite returns the log index of a write acknowledged on this node
// that the local database does not contain yet, or zero.
func (c *Cluster) pendingWrite() uint64 {
	index := c.writeIndex.Load()
	if index == 0 || c.fsm.AppliedIndex() >= index {
		return 0
	}
	return index
}

// awaitWrites blocks until the local database contains every write
// acknowledged on this node, which gives local reads read-your-writes
// consistency.
//
// The wait is bounded by the apply timeout. It can only last that long
// when the leader failed right after acknowledging a write and no new
// leader has taken over. The write is then given up on, so that later
// reads are served from the local database without waiting; they observe
// the write once a leader is back.
func (c *Cluster) awaitWrites(ctx context.Context) {
	index := c.pendingWrite()
	if index == 0 {
		return
	}
	c.waitLocal(ctx, index)
	if c.fsm.AppliedIndex() < index && ctx.Err() == nil {
		c.writeIndex.CompareAndSwap(index, 0)
	}
}

// freshRead serves a query while the local database is behind a write
// acknowledged on this node. The leader has applied that write, so it is
// asked instead, which takes one round trip rather than the wait for the
// local database to catch up. done is false when the leader could not
// answer; the local database has then been waited for and the caller reads
// from it.
func (c *Cluster) freshRead(ctx context.Context, stmt command.Statement) (rows Rows, done bool, err error) {
	rep, err := c.route(ctx, &request{Op: opQuery, Stmt: stmt}, true)
	switch {
	case err == nil:
		return newBufferedRows(rep.Rows), true, nil
	case store.IsReadOnly(err):
		rows, err = c.queryAsWrite(ctx, stmt)
		return rows, true, err
	case command.IsKind(err, command.ErrSQL):
		return nil, true, err
	}
	c.awaitWrites(ctx)
	return nil, false, nil
}

// waitLocal waits for the local database to reach index. It gives up
// silently after the apply timeout: the write is committed regardless.
func (c *Cluster) waitLocal(ctx context.Context, index uint64) {
	if index == 0 || c.fsm.AppliedIndex() >= index {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, c.cfg.ApplyTimeout)
	defer cancel()
	stop := context.AfterFunc(c.ctx, cancel)
	defer stop()
	_ = c.fsm.WaitApplied(ctx, index)
}

// ReadOptions selects how a query is served.
type ReadOptions struct {
	// Linearizable makes the result reflect every write acknowledged
	// before the call. The query is served by the leader.
	Linearizable bool
	// MaxStaleness, when positive, limits how long ago this node may last
	// have heard from the leader for a query to be served from the local
	// database. It is ignored for linearizable queries.
	MaxStaleness time.Duration
}

// isStale reports whether a node that last heard from the leader at last
// exceeds the staleness bound at time now. The leader is never stale, and
// a bound of zero or less disables the check. A node that never heard from
// a leader has a zero last and is stale under every bound.
func isStale(isLeader bool, last, now time.Time, bound time.Duration) bool {
	if bound <= 0 || isLeader {
		return false
	}
	return last.IsZero() || now.Sub(last) > bound
}

// stale reports whether this node last heard from the leader longer ago
// than bound. Contact says nothing about how far the local database is
// behind: a node working through a backlog is in contact and not stale.
func (c *Cluster) stale(bound time.Duration) bool {
	if bound <= 0 {
		return false
	}
	return isStale(c.IsLeader(), c.raft.LastContact(), time.Now(), bound)
}

// LeaderContact returns how long ago this node last heard from the leader.
// It is zero on the leader itself. ok is false when the node has not heard
// from a leader since it started.
func (c *Cluster) LeaderContact() (age time.Duration, ok bool) {
	if c.IsLeader() {
		return 0, true
	}
	last := c.raft.LastContact()
	if last.IsZero() {
		return 0, false
	}
	return time.Since(last), true
}

func (c *Cluster) errStale(bound time.Duration, why string) *command.Error {
	return command.Errorf(command.ErrStale,
		"the node has been out of contact with the leader for longer than %s and %s", bound, why)
}

// leaderWatchInterval is how often a request made on behalf of a stale
// read checks that Raft still names the node it was sent to as leader.
const leaderWatchInterval = 20 * time.Millisecond

// askWhileLeader sends req to addr and gives up as soon as Raft on this
// node no longer names a leader, or names one other than addr or from.
// from is the node that pointed at addr, which this node may still take
// for the leader. A leader that stopped responding is thereby waited for
// only as long as Raft takes to notice, not until the caller's deadline,
// while a slow answer from a healthy leader is not cut short.
func (c *Cluster) askWhileLeader(ctx context.Context, addr, from string, req *request) (*reply, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		t := time.NewTicker(leaderWatchInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if _, cur := c.Leader(); cur == "" || (cur != addr && cur != from) {
					cancel()
					return
				}
			}
		}
	}()
	rep, _, err := c.callAddr(ctx, addr, req)
	return rep, err
}

// staleRead serves a query for a node that exceeded its staleness bound.
// A statement that writes is not subject to the bound and is replicated
// like any write. A read is answered by the leader if this node knows of
// one; it does not wait for a leader to appear, so that a cut-off replica
// refuses quickly instead of holding every reader until its deadline.
func (c *Cluster) staleRead(ctx context.Context, stmt command.Statement, bound time.Duration) (Rows, error) {
	_, addr := c.Leader()
	if addr == "" || addr == c.trans.Addr() {
		return c.staleWithoutLeader(ctx, stmt, bound)
	}
	return c.staleReadFrom(ctx, addr, stmt, bound)
}

// staleWithoutLeader refuses a read on a stale node that knows no leader.
// Whether the statement reads or writes only shows when it is run, so it
// is started on the local read-only connection and its rows are dropped:
// a read is refused, and a write goes the way of every write and waits
// for a leader.
func (c *Cluster) staleWithoutLeader(ctx context.Context, stmt command.Statement, bound time.Duration) (Rows, error) {
	rows, err := c.store.Query(ctx, stmt)
	switch {
	case err == nil:
		_ = rows.Close()
		return nil, c.errStale(bound, "no leader is known")
	case store.IsReadOnly(err):
		return c.queryAsWrite(ctx, stmt)
	case command.IsKind(err, command.ErrSQL):
		return nil, err
	default:
		return nil, c.errStale(bound, "no leader is known")
	}
}

// staleReadFrom asks the node at addr, taken to be the leader, to answer
// a query. If that node names another leader, which happens right after
// leadership moved, that one is asked as well.
func (c *Cluster) staleReadFrom(ctx context.Context, addr string, stmt command.Statement, bound time.Duration) (Rows, error) {
	ctx, cancel := c.opContext(ctx)
	defer cancel()
	why := "no leader could answer"
	from := addr
	for range 2 {
		rep, err := c.askWhileLeader(ctx, addr, from, &request{Op: opQuery, Stmt: stmt})
		switch {
		case err != nil:
			return nil, c.errStale(bound, "the leader could not be reached: "+err.Error())
		case rep.Err == nil:
			return newBufferedRows(rep.Rows), nil
		case store.IsReadOnly(rep.Err):
			return c.queryAsWrite(ctx, stmt)
		case command.IsKind(rep.Err, command.ErrSQL):
			return nil, rep.Err
		}
		why = "the leader could not answer: " + rep.Err.Msg
		next := rep.Err.Leader
		if !isNotLeader(rep.Err) || next == "" || next == addr || next == c.trans.Addr() {
			break
		}
		from, addr = addr, next
	}
	return nil, c.errStale(bound, why)
}

// Query runs a single statement and returns its rows. By default the
// statement is served from the local database, which may lag slightly
// behind the leader; opts can ask for a linearizable result or bound how
// long the node may have been out of contact with the leader. A statement
// that modifies the database (such as INSERT ... RETURNING) is replicated
// like any write.
func (c *Cluster) Query(ctx context.Context, stmt command.Statement, opts ReadOptions) (Rows, error) {
	if c.closed.Load() {
		return nil, errClosed
	}
	if opts.Linearizable {
		return c.queryLinearizable(ctx, stmt)
	}
	if c.stale(opts.MaxStaleness) {
		return c.staleRead(ctx, stmt, opts.MaxStaleness)
	}
	if c.pendingWrite() != 0 {
		if rows, done, err := c.freshRead(ctx, stmt); done {
			return rows, err
		}
	}
	rows, err := c.store.Query(ctx, stmt)
	switch {
	case err == nil:
		return rows, nil
	case store.IsReadOnly(err):
		return c.queryAsWrite(ctx, stmt)
	default:
		return nil, err
	}
}

func (c *Cluster) queryLinearizable(ctx context.Context, stmt command.Statement) (Rows, error) {
	// On the leader the rows can be streamed instead of buffered.
	if c.IsLeader() {
		if cerr := c.leaderReadCheck(); cerr == nil {
			rows, err := c.store.Query(ctx, stmt)
			switch {
			case err == nil:
				return rows, nil
			case store.IsReadOnly(err):
				return c.queryAsWrite(ctx, stmt)
			default:
				return nil, err
			}
		} else if !isNotLeader(cerr) {
			return nil, cerr
		}
	}
	rep, err := c.route(ctx, &request{Op: opQuery, Stmt: stmt}, true)
	switch {
	case err == nil:
		return newBufferedRows(rep.Rows), nil
	case store.IsReadOnly(err):
		return c.queryAsWrite(ctx, stmt)
	default:
		return nil, err
	}
}

// queryAsWrite replicates a row-returning statement that modifies data.
func (c *Cluster) queryAsWrite(ctx context.Context, stmt command.Statement) (Rows, error) {
	stmt.Query = true
	resp, err := c.Execute(ctx, &command.Batch{Statements: []command.Statement{stmt}})
	if err != nil {
		return nil, err
	}
	if len(resp.Results) != 1 {
		return nil, command.Errorf(command.ErrInternal, "expected one result, got %d", len(resp.Results))
	}
	return newBufferedRows(resp.Results[0].Rows), nil
}
