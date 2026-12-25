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
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"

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
	// write is limited to a single connection so that batches and
	// transaction sessions are strictly serialized.
	write *sql.DB
	// read serves queries on connections that refuse writes.
	read *sql.DB
	// aux is used for snapshots so they never wait for the write connection.
	aux *sql.DB
}

func (h *handles) close() {
	_ = h.write.Close()
	_ = h.read.Close()
	_ = h.aux.Close()
	for _, suffix := range []string{"", "-wal", "-shm"} {
		_ = os.Remove(h.path + suffix)
	}
}

// Store is the local SQLite database of a node. It is safe for concurrent
// use.
type Store struct {
	dir string

	mu     sync.RWMutex
	gen    int
	h      *handles
	closed bool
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
	s := &Store{dir: dir}
	h, err := openHandles(s.nextPath())
	if err != nil {
		return nil, err
	}
	s.h = h
	return s, nil
}

func (s *Store) nextPath() string {
	s.gen++
	return filepath.Join(s.dir, fmt.Sprintf("db-%d.sqlite", s.gen))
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
	if h.write, err = sql.Open("sqlite", dsn(path, false)); err != nil {
		return nil, err
	}
	h.write.SetMaxOpenConns(1)
	// Touch the database so the file exists in WAL mode before readers open it.
	if err = h.write.Ping(); err != nil {
		_ = h.write.Close()
		return nil, fmt.Errorf("open database: %w", err)
	}
	if h.read, err = sql.Open("sqlite", dsn(path, true)); err != nil {
		_ = h.write.Close()
		return nil, err
	}
	if h.aux, err = sql.Open("sqlite", dsn(path, false)); err != nil {
		_ = h.write.Close()
		_ = h.read.Close()
		return nil, err
	}
	h.aux.SetMaxOpenConns(1)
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

func toArgs(stmt command.Statement) []any {
	args := make([]any, len(stmt.Args))
	for i, a := range stmt.Args {
		if a.Name != "" {
			args[i] = sql.Named(a.Name, a.Value.Any())
		} else {
			args[i] = a.Value.Any()
		}
	}
	return args
}

// querier is implemented by *sql.DB, *sql.Conn and *sql.Tx.
type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// Rows streams a result set from the local database.
type Rows struct {
	rows  *sql.Rows
	cols  []string
	types []string
	ptrs  []any
	vals  []any
}

func newRows(rows *sql.Rows) (*Rows, error) {
	cols, err := rows.Columns()
	if err != nil {
		_ = rows.Close()
		return nil, err
	}
	r := &Rows{rows: rows, cols: cols, types: make([]string, len(cols))}
	if cts, err := rows.ColumnTypes(); err == nil {
		for i, ct := range cts {
			r.types[i] = ct.DatabaseTypeName()
		}
	}
	r.vals = make([]any, len(cols))
	r.ptrs = make([]any, len(cols))
	for i := range r.vals {
		r.ptrs[i] = &r.vals[i]
	}
	return r, nil
}

// Columns returns the column names.
func (r *Rows) Columns() []string { return r.cols }

// DeclTypes returns the declared type of each column, or an empty string
// when the column is an expression.
func (r *Rows) DeclTypes() []string { return r.types }

// Next copies the next row into dest. It returns io.EOF after the last row.
func (r *Rows) Next(dest []any) error {
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return toError(err)
		}
		return io.EOF
	}
	if err := r.rows.Scan(r.ptrs...); err != nil {
		return toError(err)
	}
	copy(dest, r.vals)
	return nil
}

// Close releases the result set.
func (r *Rows) Close() error { return r.rows.Close() }

// Buffer drains the result set into memory and closes it.
func (r *Rows) Buffer() (*command.Rows, error) {
	defer func() { _ = r.Close() }()
	out := &command.Rows{Columns: r.cols, DeclTypes: r.types}
	row := make([]any, len(r.cols))
	for {
		err := r.Next(row)
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		vals := make([]command.Value, len(row))
		for i, v := range row {
			if vals[i], err = command.ToValue(v); err != nil {
				return nil, toError(err)
			}
		}
		out.Data = append(out.Data, vals)
	}
}

func query(ctx context.Context, q querier, stmt command.Statement) (*Rows, error) {
	rows, err := q.QueryContext(ctx, stmt.SQL, toArgs(stmt)...)
	if err != nil {
		return nil, toError(err)
	}
	r, err := newRows(rows)
	if err != nil {
		return nil, toError(err)
	}
	return r, nil
}

// Query runs a statement on a read-only connection and streams its rows.
// A statement that would modify the database fails with an error for which
// IsReadOnly returns true, without having changed anything.
func (s *Store) Query(ctx context.Context, stmt command.Statement) (*Rows, error) {
	h, err := s.handles()
	if err != nil {
		return nil, err
	}
	return query(ctx, h.read, stmt)
}

// Session is an open write transaction on the single write connection. While
// a Session is open no batch can be applied.
type Session struct {
	mu   sync.Mutex
	conn *sql.Conn
	done bool
}

// Begin opens a write transaction. It blocks until the write connection is
// available.
func (s *Store) Begin(ctx context.Context) (*Session, error) {
	h, err := s.handles()
	if err != nil {
		return nil, err
	}
	conn, err := h.write.Conn(ctx)
	if err != nil {
		return nil, toError(err)
	}
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		_ = conn.Close()
		return nil, toError(err)
	}
	return &Session{conn: conn}, nil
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
	if _, berr := s.conn.ExecContext(context.Background(), "BEGIN"); berr != nil {
		return err
	}
	_, _ = s.conn.ExecContext(context.Background(), "ROLLBACK")
	_ = s.conn.Close()
	s.done = true
	e := *toError(err)
	e.Msg += " (the transaction was rolled back)"
	return &e
}

func (s *Session) exec(ctx context.Context, stmt command.Statement) (command.Result, error) {
	res, err := s.conn.ExecContext(ctx, stmt.SQL, toArgs(stmt)...)
	if err != nil {
		return command.Result{}, toError(err)
	}
	var out command.Result
	out.LastInsertID, _ = res.LastInsertId()
	out.RowsAffected, _ = res.RowsAffected()
	return out, nil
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
	if _, err := s.conn.ExecContext(ctx, "PRAGMA query_only = ON"); err != nil {
		return nil, false, toError(err)
	}
	rows, err = s.query(ctx, stmt)
	if _, perr := s.conn.ExecContext(context.WithoutCancel(ctx), "PRAGMA query_only = OFF"); perr != nil {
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
	r, err := query(ctx, s.conn, stmt)
	if err != nil {
		return nil, err
	}
	return r.Buffer()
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
	_, err := s.conn.ExecContext(context.Background(), verb)
	if cerr := s.conn.Close(); err == nil {
		err = cerr
	}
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
	i := 0
	for i < len(sql) && (sql[i] == ' ' || sql[i] == '\t' || sql[i] == '\n' || sql[i] == '\r') {
		i++
	}
	start := i
	for i < len(sql) && isIdentPart(sql[i]) {
		i++
	}
	switch word := sql[start:i]; {
	case strings.EqualFold(word, "INSERT"), strings.EqualFold(word, "UPDATE"),
		strings.EqualFold(word, "DELETE"), strings.EqualFold(word, "REPLACE"):
	default:
		return false
	}
	if semi := strings.IndexByte(sql, ';'); semi >= 0 {
		return strings.TrimSpace(sql[semi+1:]) == ""
	}
	return true
}

// applyOne executes a batch consisting of a single standalone statement
// without the three round trips to the engine that an explicit transaction
// costs.
func (s *Store) applyOne(ctx context.Context, h *handles, stmt command.Statement) *command.Response {
	var sr command.StatementResult
	if stmt.Query {
		r, err := query(ctx, h.write, stmt)
		if err != nil {
			return &command.Response{Err: toError(err)}
		}
		if sr.Rows, err = r.Buffer(); err != nil {
			return &command.Response{Err: toError(err)}
		}
	} else {
		res, err := h.write.ExecContext(ctx, stmt.SQL, toArgs(stmt)...)
		if err != nil {
			return &command.Response{Err: toError(err)}
		}
		sr.Result.LastInsertID, _ = res.LastInsertId()
		sr.Result.RowsAffected, _ = res.RowsAffected()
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

// ReadSession is a read-only transaction that observes a single consistent
// state of the local database.
type ReadSession struct {
	mu   sync.Mutex
	tx   *sql.Tx
	done bool
}

// BeginRead opens a read-only transaction on the local database.
func (s *Store) BeginRead(ctx context.Context) (*ReadSession, error) {
	h, err := s.handles()
	if err != nil {
		return nil, err
	}
	tx, err := h.read.BeginTx(ctx, nil)
	if err != nil {
		return nil, toError(err)
	}
	return &ReadSession{tx: tx}, nil
}

// Query runs a statement inside the read-only transaction and buffers its
// rows.
func (r *ReadSession) Query(ctx context.Context, stmt command.Statement) (*command.Rows, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.done {
		return nil, errSessionDone
	}
	rows, err := query(ctx, r.tx, stmt)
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
	return asErr(r.tx.Rollback())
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
