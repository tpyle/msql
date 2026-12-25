package store

import (
	"container/list"
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/tpyle/msql/internal/command"
)

// Sizes of the prepared statement caches. The write connection is the only
// one of its kind and sees every statement the cluster writes; there is a
// read connection per CPU.
const (
	writeStmtCache = 128
	readStmtCache  = 32
)

var errNoDirectAccess = errors.New("the database driver does not support direct access")

// conn is a SQLite connection held as a raw driver connection, with a cache
// of prepared statements. It is not safe for concurrent use.
//
// Compiling a statement costs SQLite about as much as running a small one,
// and programs run the same few statements over and over. A cached
// statement is compiled once; SQLite recompiles it by itself when the
// schema changes.
type conn struct {
	dc    driver.Conn
	max   int
	stmts map[string]*list.Element // values are *cachedStmt
	lru   list.List                // most recently used first
	// closed guards the driver, which must not be used after Close.
	closed bool
}

type cachedStmt struct {
	sql  string
	stmt driver.Stmt
}

func openConn(drv driver.Driver, dsn string, cacheSize int) (*conn, error) {
	dc, err := drv.Open(dsn)
	if err != nil {
		return nil, err
	}
	return &conn{dc: dc, max: cacheSize, stmts: make(map[string]*list.Element)}, nil
}

// cacheable reports whether sql is one statement of a kind that is safe to
// keep prepared. Only statements that read or modify data, or control a
// transaction, qualify: some PRAGMA statements take effect when they are
// compiled rather than when they run, and schema changes are rare.
func cacheable(sql string) bool {
	switch strings.ToUpper(leadingWord(sql)) {
	case "SELECT", "INSERT", "UPDATE", "DELETE", "REPLACE", "WITH", "VALUES",
		"BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE":
		return singleStatement(sql)
	}
	return false
}

// leadingWord returns the first word of sql.
func leadingWord(sql string) string {
	i := 0
	for i < len(sql) && (sql[i] == ' ' || sql[i] == '\t' || sql[i] == '\n' || sql[i] == '\r') {
		i++
	}
	start := i
	for i < len(sql) && isIdentPart(sql[i]) {
		i++
	}
	return sql[start:i]
}

// singleStatement reports whether sql is certain to hold one statement: a
// string with no semicolon, or only a trailing one, cannot hold two.
func singleStatement(sql string) bool {
	if semi := strings.IndexByte(sql, ';'); semi >= 0 {
		return strings.TrimSpace(sql[semi+1:]) == ""
	}
	return true
}

// prepared returns the cached statement for sql, preparing it first if
// needed. It returns nil when sql is not cacheable.
func (c *conn) prepared(ctx context.Context, sql string) (driver.Stmt, error) {
	if c.closed {
		return nil, ErrClosed
	}
	if el, ok := c.stmts[sql]; ok {
		c.lru.MoveToFront(el)
		return el.Value.(*cachedStmt).stmt, nil
	}
	if c.max <= 0 || !cacheable(sql) {
		return nil, nil
	}
	p, ok := c.dc.(driver.ConnPrepareContext)
	if !ok {
		return nil, nil
	}
	st, err := p.PrepareContext(ctx, sql)
	if err != nil {
		return nil, err
	}
	if c.lru.Len() >= c.max {
		oldest := c.lru.Back()
		old := c.lru.Remove(oldest).(*cachedStmt)
		delete(c.stmts, old.sql)
		_ = old.stmt.Close()
	}
	c.stmts[sql] = c.lru.PushFront(&cachedStmt{sql: sql, stmt: st})
	return st, nil
}

// exec runs a statement that returns no rows.
func (c *conn) exec(ctx context.Context, sql string, args []driver.NamedValue) (driver.Result, error) {
	st, err := c.prepared(ctx, sql)
	if err != nil {
		return nil, err
	}
	if se, ok := st.(driver.StmtExecContext); ok {
		return se.ExecContext(ctx, args)
	}
	e, ok := c.dc.(driver.ExecerContext)
	if !ok {
		return nil, errNoDirectAccess
	}
	return e.ExecContext(ctx, sql, args)
}

// query runs a statement and returns its rows. The rows must be closed
// before the connection is used again.
func (c *conn) query(ctx context.Context, sql string, args []driver.NamedValue) (driver.Rows, error) {
	st, err := c.prepared(ctx, sql)
	if err != nil {
		return nil, err
	}
	if sq, ok := st.(driver.StmtQueryContext); ok {
		return sq.QueryContext(ctx, args)
	}
	q, ok := c.dc.(driver.QueryerContext)
	if !ok {
		return nil, errNoDirectAccess
	}
	return q.QueryContext(ctx, sql, args)
}

// run executes a statement without arguments and discards its result.
func (c *conn) run(ctx context.Context, sql string) error {
	_, err := c.exec(ctx, sql, nil)
	return err
}

// execStmt runs a statement and returns its result.
func (c *conn) execStmt(ctx context.Context, stmt command.Statement) (command.Result, error) {
	res, err := c.exec(ctx, stmt.SQL, namedArgs(stmt))
	if err != nil {
		return command.Result{}, toError(err)
	}
	var out command.Result
	out.LastInsertID, _ = res.LastInsertId()
	out.RowsAffected, _ = res.RowsAffected()
	return out, nil
}

// bufferStmt runs a statement and buffers its rows.
func (c *conn) bufferStmt(ctx context.Context, stmt command.Statement) (*command.Rows, error) {
	rows, err := queryConn(ctx, c, stmt, func(bool) {})
	if err != nil {
		return nil, err
	}
	return rows.Buffer()
}

// close finalizes the cached statements and closes the connection. It is
// safe to call more than once.
func (c *conn) close() error {
	if c.closed {
		return nil
	}
	c.closed = true
	for _, el := range c.stmts {
		_ = el.Value.(*cachedStmt).stmt.Close()
	}
	c.stmts = nil
	c.lru.Init()
	return c.dc.Close()
}

// writer is the single write connection of a database. Batches and
// transaction sessions take it in turn, which serializes all writes.
type writer struct {
	// sem holds a token while the connection is in use.
	sem chan struct{}
	c   *conn

	mu     sync.Mutex
	closed bool
	held   bool

	// schemaKnown is set while deferredFK describes the current schema.
	schemaKnown atomic.Bool
	deferredFK  bool
}

// schemaChanged records that the schema may have changed.
func (w *writer) schemaChanged() { w.schemaKnown.Store(false) }

// deferredQuery finds schema objects that may declare a deferred foreign
// key. Matching the word anywhere in the definition errs on the safe side.
const deferredQuery = `SELECT count(*) FROM (
	SELECT sql FROM sqlite_schema UNION ALL SELECT sql FROM sqlite_temp_schema
) WHERE instr(upper(sql), 'DEFERRED') > 0`

// groupSafe reports whether batches may share a transaction (see
// Store.applyGroup). The caller must hold the connection.
func (w *writer) groupSafe(ctx context.Context) bool {
	if w.schemaKnown.Load() {
		return !w.deferredFK
	}
	rows, err := w.c.bufferStmt(ctx, command.Statement{SQL: deferredQuery})
	if err != nil || len(rows.Data) != 1 {
		return false
	}
	n, ok := rows.Data[0][0].Any().(int64)
	if !ok {
		return false
	}
	w.deferredFK = n > 0
	w.schemaKnown.Store(true)
	return !w.deferredFK
}

func newWriter(c *conn) *writer {
	return &writer{sem: make(chan struct{}, 1), c: c}
}

// acquire waits for the connection.
func (w *writer) acquire(ctx context.Context) (*conn, error) {
	select {
	case w.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		<-w.sem
		return nil, ErrClosed
	}
	w.held = true
	return w.c, nil
}

// release hands the connection back. If the writer was closed meanwhile,
// the connection is closed now.
func (w *writer) release() {
	w.mu.Lock()
	w.held = false
	closed := w.closed
	w.mu.Unlock()
	if closed {
		_ = w.c.close()
	}
	<-w.sem
}

// close closes the connection, or arranges for it to be closed when its
// current user releases it. It does not wait.
func (w *writer) close() {
	w.mu.Lock()
	already, held := w.closed, w.held
	w.closed = true
	w.mu.Unlock()
	if !already && !held {
		_ = w.c.close()
	}
}
