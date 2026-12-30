package cluster

import (
	"context"
	"sync"
	"time"

	"github.com/hashicorp/raft"

	"github.com/tpyle/msql/internal/command"
	"github.com/tpyle/msql/internal/store"
)

// Tx is an interactive transaction.
type Tx interface {
	// Exec runs a statement that does not return rows.
	Exec(ctx context.Context, stmt command.Statement) (command.Result, error)
	// Query runs a statement and returns its rows.
	Query(ctx context.Context, stmt command.Statement) (Rows, error)
	// Commit makes the transaction's writes durable on the cluster.
	Commit(ctx context.Context) error
	// Rollback discards the transaction. It is safe to call after Commit.
	Rollback() error
}

var errTxDone = command.Errorf(command.ErrTxDone, "transaction has already been committed or rolled back")

// leaderTx is an interactive transaction running on the leader.
//
// While it is open it holds the node's write lock, so no other write is
// proposed, and an open write transaction on the local database, so
// statements see their own effects. The statements that modified data are
// recorded. Commit rolls the local transaction back and proposes the
// recorded statements as a single Raft entry, which then applies them on
// every node, including this one.
type leaderTx struct {
	c     *Cluster
	timer *time.Timer

	mu     sync.Mutex
	sess   *store.Session
	writes []command.Statement
	// end is nil while the transaction is open and afterwards holds the
	// error returned by further operations.
	end *command.Error
}

// beginLeaderTx opens an interactive transaction. It fails with an
// ErrNotLeader error when this node is not the leader.
func (c *Cluster) beginLeaderTx(ctx context.Context) (*leaderTx, *command.Error) {
	if err := c.writeLock.Acquire(ctx, writerWeight); err != nil {
		return nil, command.Errorf(command.ErrTimeout, "timed out waiting for other writes to finish: %v", err)
	}
	fail := func(err *command.Error) (*leaderTx, *command.Error) {
		c.writeLock.Release(writerWeight)
		return nil, err
	}
	if c.raft.State() != raft.Leader {
		return fail(c.notLeader())
	}
	// Make sure this node still leads and that its database contains every
	// committed write before the transaction starts reading from it. With
	// the write lock held no write of this term is still in flight.
	if err := c.leaderReadCheck(); err != nil {
		return fail(err)
	}
	sess, err := c.store.Begin(ctx)
	if err != nil {
		return fail(command.AsError(err))
	}
	tx := &leaderTx{c: c, sess: sess}
	tx.mu.Lock()
	tx.timer = time.AfterFunc(c.cfg.TxTimeout, func() {
		tx.abort(command.Errorf(command.ErrTxTimeout, "transaction exceeded the time limit of %s and was rolled back", c.cfg.TxTimeout))
	})
	c.txMu.Lock()
	c.txs[tx] = struct{}{}
	c.txMu.Unlock()
	tx.mu.Unlock()
	// Leadership may have been lost between the check above and the
	// registration, in which case the monitor did not see this transaction.
	if c.raft.State() != raft.Leader {
		tx.abort(command.Errorf(command.ErrLeadershipLost, "leadership was lost during the transaction"))
	}
	return tx, nil
}

// closeLocked ends the local part of the transaction: the database
// transaction is rolled back and the transaction is unregistered. The write
// lock stays held; the caller releases it.
func (tx *leaderTx) closeLocked(end *command.Error) {
	tx.end = end
	tx.timer.Stop()
	_ = tx.sess.Rollback()
	tx.c.txMu.Lock()
	delete(tx.c.txs, tx)
	tx.c.txMu.Unlock()
}

// abort ends the transaction with the given error unless it already ended.
func (tx *leaderTx) abort(reason *command.Error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.end != nil {
		return
	}
	tx.closeLocked(reason)
	tx.c.writeLock.Release(writerWeight)
}

// Rollback discards the transaction.
func (tx *leaderTx) Rollback() { tx.abort(errTxDone) }

// afterStmt ends the transaction if the database rolled it back as a side
// effect of a failed statement.
func (tx *leaderTx) afterStmt(err error) *command.Error {
	if err == nil {
		return nil
	}
	cerr := command.AsError(err)
	if tx.sess.Done() {
		tx.closeLocked(cerr)
		tx.c.writeLock.Release(writerWeight)
	}
	return cerr
}

func (tx *leaderTx) exec(ctx context.Context, stmt command.Statement) (command.Result, *command.Error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.end != nil {
		return command.Result{}, tx.end
	}
	if err := store.Check(stmt.SQL); err != nil {
		return command.Result{}, err
	}
	res, err := tx.sess.Exec(ctx, stmt)
	if err != nil {
		return command.Result{}, tx.afterStmt(err)
	}
	stmt.Query = false
	tx.writes = append(tx.writes, stmt)
	return res, nil
}

func (tx *leaderTx) query(ctx context.Context, stmt command.Statement) (*command.Rows, *command.Error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.end != nil {
		return nil, tx.end
	}
	rows, wrote, err := tx.sess.Query(ctx, stmt, func() *command.Error { return store.Check(stmt.SQL) })
	if err != nil {
		return nil, tx.afterStmt(err)
	}
	if wrote {
		stmt.Query = true
		tx.writes = append(tx.writes, stmt)
	}
	return rows, nil
}

// commit replicates the transaction's writes. It returns the Raft index at
// which they were applied, or zero for a transaction without writes.
func (tx *leaderTx) commit() (uint64, *command.Error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.end != nil {
		return 0, tx.end
	}
	tx.closeLocked(errTxDone)
	defer tx.c.writeLock.Release(writerWeight)
	if len(tx.writes) == 0 {
		return 0, nil
	}
	data, err := command.EncodeBatch(&command.Batch{Statements: tx.writes})
	if err != nil {
		return 0, command.AsError(err)
	}
	rep := tx.c.propose(data)
	if isNotLeader(rep.Err) {
		// The entry was never accepted by Raft, so nothing was written.
		return 0, command.Errorf(command.ErrLeadershipLost, "leadership was lost before the transaction could be committed")
	}
	return rep.Index, rep.Err
}

// asErr converts a possibly nil *command.Error into an error interface.
func asErr(e *command.Error) error {
	if e == nil {
		return nil
	}
	return e
}

// localTx exposes a leaderTx running on this node as a Tx.
type localTx struct{ tx *leaderTx }

func (l localTx) Exec(ctx context.Context, stmt command.Statement) (command.Result, error) {
	res, err := l.tx.exec(ctx, stmt)
	return res, asErr(err)
}

func (l localTx) Query(ctx context.Context, stmt command.Statement) (Rows, error) {
	rows, err := l.tx.query(ctx, stmt)
	if err != nil {
		return nil, err
	}
	return newBufferedRows(rows), nil
}

func (l localTx) Commit(context.Context) error {
	_, err := l.tx.commit()
	return asErr(err)
}

func (l localTx) Rollback() error {
	l.tx.Rollback()
	return nil
}

// remoteTx drives a leaderTx on another node over a dedicated connection.
// Losing the connection makes the leader roll the transaction back.
type remoteTx struct {
	c *Cluster

	mu   sync.Mutex
	pc   *peerConn
	done bool
}

// call sends one transaction request. final marks requests after which the
// connection is free again.
func (r *remoteTx) call(ctx context.Context, req *request, final bool) (*reply, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.done {
		return nil, errTxDone
	}
	rep, sent, err := r.pc.call(ctx, req)
	if err != nil {
		r.done = true
		r.c.pool.discard(r.pc)
		if req.Op == opCommit && sent {
			return nil, command.Errorf(command.ErrResultUnknown,
				"connection to the leader failed during commit; the transaction may or may not have been applied: %v", err)
		}
		return nil, command.Errorf(command.ErrLeadershipLost, "connection to the leader was lost; the transaction was rolled back: %v", err)
	}
	if final {
		r.done = true
		r.c.pool.put(r.pc)
	}
	if rep.Err != nil {
		return nil, rep.Err
	}
	return rep, nil
}

func (r *remoteTx) Exec(ctx context.Context, stmt command.Statement) (command.Result, error) {
	rep, err := r.call(ctx, &request{Op: opTxExec, Stmt: stmt}, false)
	if err != nil {
		return command.Result{}, err
	}
	return rep.Result, nil
}

func (r *remoteTx) Query(ctx context.Context, stmt command.Statement) (Rows, error) {
	rep, err := r.call(ctx, &request{Op: opTxQuery, Stmt: stmt}, false)
	if err != nil {
		return nil, err
	}
	return newBufferedRows(rep.Rows), nil
}

func (r *remoteTx) Commit(ctx context.Context) error {
	rep, err := r.call(ctx, &request{Op: opCommit}, true)
	if err != nil {
		return err
	}
	r.c.noteWrite(rep.Index)
	return nil
}

func (r *remoteTx) Rollback() error {
	ctx, cancel := context.WithTimeout(r.c.ctx, r.c.cfg.ApplyTimeout)
	defer cancel()
	_, err := r.call(ctx, &request{Op: opRollback}, true)
	if command.IsKind(err, command.ErrTxDone) || command.IsKind(err, command.ErrLeadershipLost) {
		// Already finished or already rolled back by the leader.
		return nil
	}
	return err
}

// readTx is a read-only transaction on the local database.
type readTx struct{ sess *store.ReadSession }

func (r readTx) Exec(context.Context, command.Statement) (command.Result, error) {
	return command.Result{}, &command.Error{Kind: command.ErrSQL, Code: 8, Msg: "cannot write in a read-only transaction"}
}

func (r readTx) Query(ctx context.Context, stmt command.Statement) (Rows, error) {
	rows, err := r.sess.Query(ctx, stmt)
	if err != nil {
		return nil, err
	}
	return newBufferedRows(rows), nil
}

func (r readTx) Commit(context.Context) error { return r.sess.End() }
func (r readTx) Rollback() error              { return r.sess.End() }

// BeginRead opens a read-only transaction on a consistent snapshot of the
// local database. It involves no other node. With a positive maxStaleness
// it fails with an ErrStale error when this node last heard from the
// leader longer ago than that; unlike a single query it is not handed to
// the leader, where it would have to run as a read-write transaction and
// hold the cluster-wide write lock.
func (c *Cluster) BeginRead(ctx context.Context, maxStaleness time.Duration) (Tx, error) {
	if c.closed.Load() {
		return nil, errClosed
	}
	if c.stale(maxStaleness) {
		return nil, c.errStale(maxStaleness, "a local transaction would read outdated data")
	}
	c.awaitWrites(ctx)
	sess, err := c.store.BeginRead(ctx)
	if err != nil {
		return nil, err
	}
	return readTx{sess}, nil
}

// Begin opens a transaction.
//
// With localReadOnly true it behaves like BeginRead without a staleness
// bound. Otherwise it is an interactive read-write transaction executed on
// the leader: statements observe the transaction's own writes and nothing
// becomes visible to others until Commit. Only one read-write transaction
// runs in the cluster at a time.
func (c *Cluster) Begin(ctx context.Context, localReadOnly bool) (Tx, error) {
	if localReadOnly {
		return c.BeginRead(ctx, 0)
	}
	if c.closed.Load() {
		return nil, errClosed
	}
	ctx, cancel := c.opContext(ctx)
	defer cancel()
	var out Tx
	err := c.forLeader(ctx, func(local bool, addr string) (bool, error) {
		if local {
			tx, err := c.beginLeaderTx(ctx)
			if isNotLeader(err) {
				return true, nil
			}
			if err != nil {
				return false, err
			}
			out = localTx{tx}
			return false, nil
		}
		pc, err := c.pool.get(ctx, addr)
		if err != nil {
			return true, nil
		}
		rep, _, err := pc.call(ctx, &request{Op: opBegin})
		if err != nil {
			c.pool.discard(pc)
			return true, nil
		}
		if rep.Err != nil {
			c.pool.put(pc)
			if isNotLeader(rep.Err) {
				return true, nil
			}
			return false, rep.Err
		}
		out = &remoteTx{c: c, pc: pc}
		return false, nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
