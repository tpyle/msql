// Package store wraps the local SQLite database of a node. It applies
// replicated statement batches, serves local reads, runs interactive
// transaction sessions and produces and restores snapshots.
//
// The database file is a cache of the replicated log: Open always starts
// from an empty database and relies on the caller (Raft) to rebuild the
// contents from a snapshot and the log.
package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"modernc.org/sqlite"

	"github.com/tpyle/msql/internal/command"
)

// sqliteReadOnly is the primary SQLite result code for a write attempted on
// a read-only connection.
const sqliteReadOnly = 8

// ErrClosed is returned by operations on a closed Store.
var ErrClosed = command.Errorf(command.ErrClosed, "store is closed")

// handles groups the connection pools opened on one database file.
type handles struct {
	path string
	// write is the single write connection, so that batches and
	// transaction sessions are strictly serialized.
	write *writer
	// read serves queries on connections that refuse writes.
	read *connPool
	// aux is used for snapshots so they never wait for the write connection.
	aux *sql.DB
}

// close closes the connections and deletes the database files. The files
// are deleted once the last read connection is gone, which is right away
// unless a reader is still using one; close does not wait for that.
func (h *handles) close() {
	h.write.close()
	h.read.close()
	_ = h.aux.Close()
	select {
	case <-h.read.drained:
		h.remove()
	default:
		go func() {
			<-h.read.drained
			h.remove()
		}()
	}
}

func (h *handles) remove() {
	for _, suffix := range []string{"", "-wal", "-shm"} {
		_ = os.Remove(h.path + suffix)
	}
}

// Store is the local SQLite database of a node. It is safe for concurrent
// use.
type Store struct {
	dir string
	// id is part of every file name of this store. A store that was
	// closed while a reader was still at work deletes its files late; a
	// store opened in the same directory meanwhile must not lose its own.
	id string

	mu     sync.RWMutex
	gen    int
	h      *handles
	closed bool

	// grouped counts the batches applied in a shared transaction and
	// regrouped the times a shared transaction was given up.
	grouped   atomic.Uint64
	regrouped atomic.Uint64
}

// Open creates an empty database inside dir, removing database files left
// behind by a previous run.
func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create store directory: %w", err)
	}
	stale, err := filepath.Glob(filepath.Join(dir, "db-*.sqlite*"))
	if err != nil {
		return nil, err
	}
	for _, f := range stale {
		if err := os.Remove(f); err != nil {
			return nil, fmt.Errorf("remove stale database file: %w", err)
		}
	}
	s := &Store{dir: dir, id: rand.Text()[:12]}
	h, err := openHandles(s.nextPath())
	if err != nil {
		return nil, err
	}
	s.h = h
	return s, nil
}

func (s *Store) nextPath() string {
	s.gen++
	return filepath.Join(s.dir, fmt.Sprintf("db-%s-%d.sqlite", strings.ToLower(s.id), s.gen))
}

func dsn(path string, readOnly bool) string {
	q := url.Values{}
	q.Add("_pragma", "journal_mode(WAL)")
	// The Raft log is the durable record; the database is rebuilt from it
	// on startup, so fsync on the database itself is unnecessary.
	q.Add("_pragma", "synchronous(OFF)")
	q.Add("_pragma", "foreign_keys(ON)")
	q.Add("_pragma", "busy_timeout(10000)")
	if readOnly {
		q.Add("_pragma", "query_only(ON)")
	}
	if exclusiveVFS != "" {
		q.Set("vfs", exclusiveVFS)
	}
	q.Set("_time_format", "sqlite")
	return "file:" + (&url.URL{Path: path}).EscapedPath() + "?" + q.Encode()
}

func openHandles(path string) (*handles, error) {
	h := &handles{path: path}
	var err error
	if h.aux, err = sql.Open("sqlite", dsn(path, false)); err != nil {
		return nil, err
	}
	h.aux.SetMaxOpenConns(1)
	drv := h.aux.Driver()
	// Opening the write connection creates the file in WAL mode before any
	// reader opens it.
	wc, err := openConn(drv, dsn(path, false), writeStmtCache)
	if err != nil {
		_ = h.aux.Close()
		return nil, fmt.Errorf("open database: %w", toError(err))
	}
	h.write = newWriter(wc)
	h.read = newConnPool(drv, dsn(path, true))
	return h, nil
}

func (s *Store) handles() (*handles, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	return s.h, nil
}

// readConn takes a read connection from the pool of the current database.
// A restore can replace the database between looking it up and asking its
// pool, which is then closed; the connection is taken from the new one.
func (s *Store) readConn() (*connPool, *conn, error) {
	for {
		h, err := s.handles()
		if err != nil {
			return nil, nil, err
		}
		c, err := h.read.get()
		if err == nil {
			return h.read, c, nil
		}
		if !errors.Is(err, ErrClosed) {
			return nil, nil, toError(err)
		}
		// The pool is closed: either the database was replaced, or the
		// store is closing and has not said so yet.
		if cur, herr := s.handles(); herr != nil || cur == h {
			return nil, nil, ErrClosed
		}
	}
}

// Close releases the database and deletes its files.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	s.h.close()
	return nil
}

// toError converts an engine error into a structured error.
func toError(err error) *command.Error {
	if err == nil {
		return nil
	}
	var ce *command.Error
	if errors.As(err, &ce) {
		return ce
	}
	var se *sqlite.Error
	if errors.As(err, &se) {
		return &command.Error{Kind: command.ErrSQL, Code: se.Code(), Msg: se.Error()}
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return &command.Error{Kind: command.ErrTimeout, Msg: err.Error()}
	}
	return &command.Error{Kind: command.ErrSQL, Msg: err.Error()}
}

// IsReadOnly reports whether err was caused by a write attempted on a
// read-only connection.
func IsReadOnly(err error) bool {
	var ce *command.Error
	return errors.As(err, &ce) && ce.Kind == command.ErrSQL && ce.Code&0xff == sqliteReadOnly
}

// Query runs a statement on a read-only connection and streams its rows.
// A statement that would modify the database fails with an error for which
// IsReadOnly returns true, without having changed anything.
func (s *Store) Query(ctx context.Context, stmt command.Statement) (*Rows, error) {
	pool, c, err := s.readConn()
	if err != nil {
		return nil, err
	}
	return queryConn(ctx, c, stmt, func(healthy bool) { pool.put(c, healthy) })
}

// Session is an open write transaction on the single write connection. While
// a Session is open no batch can be applied.
type Session struct {
	mu   sync.Mutex
	w    *writer
	conn *conn
	done bool
}

// Begin opens a write transaction. It blocks until the write connection is
// available.
func (s *Store) Begin(ctx context.Context) (*Session, error) {
	h, err := s.handles()
	if err != nil {
		return nil, err
	}
	conn, err := h.write.acquire(ctx)
	if err != nil {
		return nil, toError(err)
	}
	if err := conn.run(ctx, "BEGIN IMMEDIATE"); err != nil {
		h.write.release()
		return nil, toError(err)
	}
	return &Session{w: h.write, conn: conn}, nil
}

var errSessionDone = command.Errorf(command.ErrTxDone, "transaction has already been committed or rolled back")

// Exec runs a statement inside the transaction.
func (s *Session) Exec(ctx context.Context, stmt command.Statement) (command.Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return command.Result{}, errSessionDone
	}
	res, err := s.exec(ctx, stmt)
	return res, s.afterError(err)
}

// Done reports whether the transaction has ended, either explicitly or
// because the database rolled it back after a failed statement.
func (s *Session) Done() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.done
}

// afterError inspects the connection after a failed statement. Most errors
// only undo the failing statement, but some make SQLite roll back the whole
// transaction. Continuing on such a connection would run statements outside
// any transaction, so the session is ended instead.
func (s *Session) afterError(err error) error {
	if err == nil {
		return nil
	}
	// BEGIN fails while a transaction is still open.
	if berr := s.conn.run(context.Background(), "BEGIN"); berr != nil {
		return err
	}
	_ = s.conn.run(context.Background(), "ROLLBACK")
	s.w.release()
	s.done = true
	e := *toError(err)
	e.Msg += " (the transaction was rolled back)"
	return &e
}

func (s *Session) exec(ctx context.Context, stmt command.Statement) (command.Result, error) {
	return s.conn.execStmt(ctx, stmt)
}

// Query runs a statement inside the transaction and buffers its rows. The
// returned flag reports whether the statement modified the database (for
// example INSERT ... RETURNING). allowWrite is consulted before such a
// statement is executed; a non-nil result is returned as the error and the
// statement does not run.
func (s *Session) Query(ctx context.Context, stmt command.Statement, allowWrite func() *command.Error) (rows *command.Rows, wrote bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return nil, false, errSessionDone
	}
	// Run the statement with writes disabled first: a statement that
	// succeeds this way is known to be a pure read.
	if err := s.conn.run(ctx, "PRAGMA query_only = ON"); err != nil {
		return nil, false, toError(err)
	}
	rows, err = s.query(ctx, stmt)
	if perr := s.conn.run(context.WithoutCancel(ctx), "PRAGMA query_only = OFF"); perr != nil {
		return nil, false, toError(perr)
	}
	if err == nil {
		return rows, false, nil
	}
	if !IsReadOnly(err) {
		return nil, false, s.afterError(err)
	}
	if allowWrite != nil {
		if cerr := allowWrite(); cerr != nil {
			return nil, false, cerr
		}
	}
	rows, err = s.query(ctx, stmt)
	if err != nil {
		return nil, false, s.afterError(err)
	}
	return rows, true, nil
}

func (s *Session) query(ctx context.Context, stmt command.Statement) (*command.Rows, error) {
	return s.conn.bufferStmt(ctx, stmt)
}

// Rollback discards the transaction and releases the write connection. It
// is safe to call more than once.
func (s *Session) Rollback() error {
	return s.finish("ROLLBACK")
}

func (s *Session) finish(verb string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return nil
	}
	s.done = true
	err := s.conn.run(context.Background(), verb)
	s.w.release()
	return asErr(err)
}

// asErr is toError returning a plain error interface, so that a nil
// *command.Error does not become a non-nil error value.
func asErr(err error) error {
	if e := toError(err); e != nil {
		return e
	}
	return nil
}

// standalone reports whether sql is certain to be one plain data
// modification statement. Such a statement is atomic by itself, so it can
// run without an enclosing transaction. The test is deliberately narrow:
// anything it does not recognise is run inside a transaction.
//
// A string without a semicolon holds at most one statement. The leading
// keyword is restricted because some statements change the transaction
// state of the connection instead of data (SAVEPOINT, for example, opens a
// transaction when none is active).
func standalone(sql string) bool {
	switch word := leadingWord(sql); {
	case strings.EqualFold(word, "INSERT"), strings.EqualFold(word, "UPDATE"),
		strings.EqualFold(word, "DELETE"), strings.EqualFold(word, "REPLACE"):
		return singleStatement(sql)
	}
	return false
}

// applyOne executes a batch consisting of a single standalone statement
// without the three round trips to the engine that an explicit transaction
// costs.
func (s *Store) applyOne(ctx context.Context, h *handles, stmt command.Statement) *command.Response {
	c, err := h.write.acquire(ctx)
	if err != nil {
		return &command.Response{Err: toError(err)}
	}
	defer h.write.release()
	var sr command.StatementResult
	if stmt.Query {
		sr.Rows, err = c.bufferStmt(ctx, stmt)
	} else {
		sr.Result, err = c.execStmt(ctx, stmt)
	}
	if err != nil {
		return &command.Response{Err: toError(err)}
	}
	return &command.Response{Results: []command.StatementResult{sr}}
}

// Apply executes a batch atomically on the write connection. A failing
// statement rolls the whole batch back and is reported in the response.
func (s *Store) Apply(batch *command.Batch) *command.Response {
	ctx := context.Background()
	if len(batch.Statements) == 1 && standalone(batch.Statements[0].SQL) {
		h, err := s.handles()
		if err != nil {
			return &command.Response{Err: toError(err)}
		}
		return s.applyOne(ctx, h, batch.Statements[0])
	}
	if h, err := s.handles(); err == nil && !plainDML(batch) {
		// The batch may change the schema.
		h.write.schemaChanged()
	}
	sess, err := s.Begin(ctx)
	if err != nil {
		return &command.Response{Err: toError(err)}
	}
	resp := &command.Response{Results: make([]command.StatementResult, 0, len(batch.Statements))}
	for _, stmt := range batch.Statements {
		var sr command.StatementResult
		if stmt.Query {
			sr.Rows, err = sess.query(ctx, stmt)
		} else {
			sr.Result, err = sess.exec(ctx, stmt)
		}
		if err != nil {
			_ = sess.Rollback()
			return &command.Response{Err: toError(err)}
		}
		resp.Results = append(resp.Results, sr)
	}
	if err := sess.finish("COMMIT"); err != nil {
		return &command.Response{Err: toError(err)}
	}
	return resp
}

// plainDML reports whether every statement of a batch is a standalone data
// modification statement.
func plainDML(batch *command.Batch) bool {
	if len(batch.Statements) == 0 {
		return false
	}
	for _, stmt := range batch.Statements {
		if !standalone(stmt.SQL) {
			return false
		}
	}
	return true
}

// ApplyAll applies batches in order, each atomically, exactly as calling
// Apply for each would. Consecutive batches of plain data modification
// statements share one database transaction, which costs far less than a
// transaction each.
func (s *Store) ApplyAll(batches []*command.Batch) []*command.Response {
	out := make([]*command.Response, len(batches))
	for i := 0; i < len(batches); {
		j := i
		for j < len(batches) && plainDML(batches[j]) {
			j++
		}
		if j-i >= 2 {
			if s.applyGroup(batches[i:j], out[i:j]) {
				s.grouped.Add(uint64(j - i))
				i = j
				continue
			}
			s.regrouped.Add(1)
		}
		// One batch, a batch that cannot share a transaction, or a group
		// that has to be applied again one batch at a time.
		j = max(j, i+1)
		for ; i < j; i++ {
			out[i] = s.Apply(batches[i])
		}
	}
	return out
}

// entrySavepoint brackets a batch of several statements inside a group.
const entrySavepoint = "msql_entry"

// applyGroup applies batches of plain data modification statements in one
// database transaction and stores their responses in out. It reports false,
// having changed nothing, when the result could differ from applying each
// batch in a transaction of its own; the caller then does that instead.
//
// Which batches end up in a group depends on timing and differs between
// nodes, while the outcome of every batch must not. Inside a shared
// transaction a failing statement still only undoes itself, and a failing
// batch is undone through a savepoint, so the outcome is the same with
// these exceptions, all of which make applyGroup give up:
//
//   - A statement that rolls back the whole transaction (ON CONFLICT
//     ROLLBACK, RAISE(ROLLBACK), a full disk) would undo earlier batches.
//   - Deferred foreign keys are checked on COMMIT, so a batch could be
//     judged together with later ones. Groups are not used at all while the
//     schema declares any.
//   - COMMIT fails.
func (s *Store) applyGroup(batches []*command.Batch, out []*command.Response) (ok bool) {
	ctx := context.Background()
	h, err := s.handles()
	if err != nil {
		return false
	}
	c, err := h.write.acquire(ctx)
	if err != nil {
		return false
	}
	defer h.write.release()
	if !h.write.groupSafe(ctx) {
		return false
	}
	if err := c.run(ctx, "BEGIN IMMEDIATE"); err != nil {
		return false
	}
	defer func() {
		if !ok {
			_ = c.run(ctx, "ROLLBACK")
		}
	}()
	for i, batch := range batches {
		multi := len(batch.Statements) > 1
		if multi {
			if err := c.run(ctx, "SAVEPOINT "+entrySavepoint); err != nil {
				return false
			}
		}
		resp := &command.Response{Results: make([]command.StatementResult, 0, len(batch.Statements))}
		for _, stmt := range batch.Statements {
			var sr command.StatementResult
			if stmt.Query {
				sr.Rows, err = c.bufferStmt(ctx, stmt)
			} else {
				sr.Result, err = c.execStmt(ctx, stmt)
			}
			if err != nil {
				break
			}
			resp.Results = append(resp.Results, sr)
		}
		if err != nil {
			// BEGIN only succeeds when the failure ended the transaction.
			if c.run(ctx, "BEGIN") == nil {
				return false
			}
			if multi {
				if c.run(ctx, "ROLLBACK TO "+entrySavepoint) != nil {
					return false
				}
			}
			resp = &command.Response{Err: toError(err)}
		}
		if multi {
			if err := c.run(ctx, "RELEASE "+entrySavepoint); err != nil {
				return false
			}
		}
		out[i] = resp
	}
	if err := c.run(ctx, "COMMIT"); err != nil {
		return false
	}
	return true
}

// ReadSession is a read-only transaction that observes a single consistent
// state of the local database.
type ReadSession struct {
	mu   sync.Mutex
	pool *connPool
	conn *conn
	done bool
}

// BeginRead opens a read-only transaction on the local database.
func (s *Store) BeginRead(ctx context.Context) (*ReadSession, error) {
	pool, c, err := s.readConn()
	if err != nil {
		return nil, err
	}
	if err := c.run(ctx, "BEGIN"); err != nil {
		pool.put(c, false)
		return nil, toError(err)
	}
	return &ReadSession{pool: pool, conn: c}, nil
}

// Query runs a statement inside the read-only transaction and buffers its
// rows.
func (r *ReadSession) Query(ctx context.Context, stmt command.Statement) (*command.Rows, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.done {
		return nil, errSessionDone
	}
	rows, err := queryConn(ctx, r.conn, stmt, func(bool) {})
	if err != nil {
		return nil, err
	}
	return rows.Buffer()
}

// End closes the read-only transaction. It is safe to call more than once.
func (r *ReadSession) End() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.done {
		return nil
	}
	r.done = true
	err := r.conn.run(context.Background(), "ROLLBACK")
	r.pool.put(r.conn, err == nil)
	return asErr(err)
}

// Snapshot writes a consistent copy of the database to a new file at path.
// It reflects every batch applied before the call and no open Session.
func (s *Store) Snapshot(path string) error {
	h, err := s.handles()
	if err != nil {
		return err
	}
	if _, err := h.aux.Exec("VACUUM INTO ?", path); err != nil {
		return fmt.Errorf("snapshot database: %w", err)
	}
	return nil
}

// Restore replaces the database with the snapshot read from r. Result sets
// and sessions opened before the call keep observing the previous contents.
func (s *Store) Restore(r io.Reader) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	path := s.nextPath()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("restore database: %w", err)
	}
	if _, err := io.Copy(f, r); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return fmt.Errorf("restore database: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return fmt.Errorf("restore database: %w", err)
	}
	h, err := openHandles(path)
	if err != nil {
		_ = os.Remove(path)
		return fmt.Errorf("restore database: %w", err)
	}
	old := s.h
	s.h = h
	// Closing may wait for connections that are still in use.
	go old.close()
	return nil
}
