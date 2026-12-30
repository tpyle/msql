package msql

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"time"

	"github.com/tpyle/msql/internal/cluster"
	"github.com/tpyle/msql/internal/command"
)

// contextTimeout derives contexts bounded by a fixed duration.
type contextTimeout time.Duration

func (t contextTimeout) context() (context.Context, context.CancelFunc) {
	d := time.Duration(t)
	if d <= 0 {
		d = time.Minute
	}
	return context.WithTimeout(context.Background(), d)
}

// connector implements driver.Connector for a Node.
type connector struct{ n *Node }

// Connect implements driver.Connector. Connections are cheap: they share
// the node and hold no resources of their own outside a transaction.
func (c *connector) Connect(context.Context) (driver.Conn, error) {
	return &conn{n: c.n}, nil
}

// Driver implements driver.Connector.
func (c *connector) Driver() driver.Driver { return drv{} }

// drv is the driver.Driver reported by the connector. Connections can only
// be created from a Node, not from a data source name.
type drv struct{}

// Open implements driver.Driver and always fails.
func (drv) Open(string) (driver.Conn, error) {
	return nil, errors.New("msql: connections cannot be opened from a data source name; use msql.Open and Node.DB")
}

// conn implements driver.Conn on top of a Node.
type conn struct {
	n  *Node
	tx cluster.Tx
}

var (
	_ driver.Conn               = (*conn)(nil)
	_ driver.ConnBeginTx        = (*conn)(nil)
	_ driver.ConnPrepareContext = (*conn)(nil)
	_ driver.ExecerContext      = (*conn)(nil)
	_ driver.QueryerContext     = (*conn)(nil)
	_ driver.Pinger             = (*conn)(nil)
	_ driver.SessionResetter    = (*conn)(nil)
)

func toStatement(query string, args []driver.NamedValue) (command.Statement, error) {
	stmt := command.Statement{SQL: query}
	if len(args) > 0 {
		stmt.Args = make([]command.Arg, len(args))
	}
	for i, a := range args {
		v, err := command.ToValue(a.Value)
		if err != nil {
			return stmt, err
		}
		stmt.Args[i] = command.Arg{Name: a.Name, Value: v}
	}
	return stmt, nil
}

// Prepare implements driver.Conn. Statements are not prepared ahead of
// time; the SQL text is sent with every execution.
func (c *conn) Prepare(query string) (driver.Stmt, error) {
	return &stmt{c: c, query: query}, nil
}

// PrepareContext implements driver.ConnPrepareContext.
func (c *conn) PrepareContext(_ context.Context, query string) (driver.Stmt, error) {
	return c.Prepare(query)
}

// Close implements driver.Conn.
func (c *conn) Close() error {
	if c.tx != nil {
		err := c.tx.Rollback()
		c.tx = nil
		return convertErr(err)
	}
	return nil
}

// ResetSession implements driver.SessionResetter. A connection returned to
// the pool with a transaction still open is discarded.
func (c *conn) ResetSession(context.Context) error {
	if c.tx != nil {
		return driver.ErrBadConn
	}
	return nil
}

// Ping implements driver.Pinger. It verifies that the node is running; it
// does not require a leader.
func (c *conn) Ping(ctx context.Context) error {
	rows, err := c.n.c.Query(ctx, command.Statement{SQL: "SELECT 1"}, cluster.ReadOptions{})
	if err != nil {
		return convertErr(err)
	}
	return rows.Close()
}

// Begin implements driver.Conn.
func (c *conn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

// BeginTx implements driver.ConnBeginTx.
//
// Read-write transactions run on the leader and are serializable, which
// satisfies every isolation level. A transaction started with
// sql.TxOptions.ReadOnly under ReadLocal consistency reads a stable
// snapshot of the local database instead and involves no other node; it
// fails with ErrStale when the node exceeds its staleness bound.
func (c *conn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if c.tx != nil {
		return nil, errors.New("msql: a transaction is already open on this connection")
	}
	var t cluster.Tx
	var err error
	if opts.ReadOnly && consistencyFrom(ctx, c.n.consistency) == ReadLocal {
		t, err = c.n.c.BeginRead(ctx, stalenessFrom(ctx, c.n.maxStaleness))
	} else {
		t, err = c.n.c.Begin(ctx, false)
	}
	if err != nil {
		return nil, convertErr(err)
	}
	c.tx = t
	return &tx{c: c}, nil
}

// ExecContext implements driver.ExecerContext.
func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	s, err := toStatement(query, args)
	if err != nil {
		return nil, err
	}
	if c.tx != nil {
		res, err := c.tx.Exec(ctx, s)
		if err != nil {
			return nil, convertErr(err)
		}
		return result{res}, nil
	}
	resp, err := c.n.c.Execute(ctx, &command.Batch{Statements: []command.Statement{s}})
	if err != nil {
		return nil, convertErr(err)
	}
	if len(resp.Results) == 0 {
		return result{}, nil
	}
	return result{resp.Results[len(resp.Results)-1].Result}, nil
}

// QueryContext implements driver.QueryerContext.
func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	s, err := toStatement(query, args)
	if err != nil {
		return nil, err
	}
	var r cluster.Rows
	if c.tx != nil {
		r, err = c.tx.Query(ctx, s)
	} else {
		r, err = c.n.c.Query(ctx, s, cluster.ReadOptions{
			Linearizable: consistencyFrom(ctx, c.n.consistency) == ReadLinearizable,
			MaxStaleness: stalenessFrom(ctx, c.n.maxStaleness),
		})
	}
	if err != nil {
		return nil, convertErr(err)
	}
	return newRows(r), nil
}

// tx implements driver.Tx.
type tx struct{ c *conn }

// Commit implements driver.Tx.
func (t *tx) Commit() error {
	inner := t.c.tx
	if inner == nil {
		return convertErr(command.Errorf(command.ErrTxDone, "transaction has already been committed or rolled back"))
	}
	t.c.tx = nil
	return convertErr(inner.Commit(context.Background()))
}

// Rollback implements driver.Tx.
func (t *tx) Rollback() error {
	inner := t.c.tx
	if inner == nil {
		return nil
	}
	t.c.tx = nil
	return convertErr(inner.Rollback())
}

// stmt implements driver.Stmt by re-sending the SQL text on every use.
type stmt struct {
	c     *conn
	query string
}

var (
	_ driver.StmtExecContext  = (*stmt)(nil)
	_ driver.StmtQueryContext = (*stmt)(nil)
)

// Close implements driver.Stmt.
func (s *stmt) Close() error { return nil }

// NumInput implements driver.Stmt. The number of parameters is not known
// before execution.
func (s *stmt) NumInput() int { return -1 }

func named(args []driver.Value) []driver.NamedValue {
	out := make([]driver.NamedValue, len(args))
	for i, a := range args {
		out[i] = driver.NamedValue{Ordinal: i + 1, Value: a}
	}
	return out
}

// Exec implements driver.Stmt.
func (s *stmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.c.ExecContext(context.Background(), s.query, named(args))
}

// Query implements driver.Stmt.
func (s *stmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.c.QueryContext(context.Background(), s.query, named(args))
}

// ExecContext implements driver.StmtExecContext.
func (s *stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.c.ExecContext(ctx, s.query, args)
}

// QueryContext implements driver.StmtQueryContext.
func (s *stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.c.QueryContext(ctx, s.query, args)
}

// result implements driver.Result.
type result struct{ r command.Result }

// LastInsertId implements driver.Result.
func (r result) LastInsertId() (int64, error) { return r.r.LastInsertID, nil }

// RowsAffected implements driver.Result.
func (r result) RowsAffected() (int64, error) { return r.r.RowsAffected, nil }

// rows implements driver.Rows.
type rows struct {
	r   cluster.Rows
	buf []any
}

// newRows wraps a result set. One read from the local database can store
// its columns directly into the program's destinations and is returned as
// a scanRows; database/sql detects that capability from the type.
func newRows(r cluster.Rows) driver.Rows {
	if cs, ok := r.(cluster.ColumnScanner); ok && cs.CanScan() {
		return &scanRows{rows: rows{r: r}, cs: cs}
	}
	return &rows{r: r, buf: make([]any, len(r.Columns()))}
}

// scanRows is a result set whose columns are stored directly into the
// destinations passed to Scan, without an intermediate driver.Value.
type scanRows struct {
	rows
	cs cluster.ColumnScanner
}

var _ driver.RowsColumnScanner = (*scanRows)(nil)

// Next implements driver.Rows. database/sql calls NextRow and ScanColumn
// instead; Next serves callers that use the driver directly.
func (r *scanRows) Next(dest []driver.Value) error {
	if r.buf == nil {
		r.buf = make([]any, len(r.r.Columns()))
	}
	return r.rows.Next(dest)
}

// NextRow implements driver.RowsColumnScanner.
func (r *scanRows) NextRow() error {
	if err := r.cs.NextRow(); err != nil {
		if err == io.EOF {
			return io.EOF
		}
		return convertErr(err)
	}
	return nil
}

// ScanColumn implements driver.RowsColumnScanner.
func (r *scanRows) ScanColumn(scanCtx driver.ScanContext, index int, dest any) error {
	return convertErr(r.cs.ScanColumn(scanCtx, index, dest))
}

var _ driver.RowsColumnTypeDatabaseTypeName = (*rows)(nil)

// Columns implements driver.Rows.
func (r *rows) Columns() []string { return r.r.Columns() }

// Close implements driver.Rows.
func (r *rows) Close() error { return convertErr(r.r.Close()) }

// Next implements driver.Rows.
func (r *rows) Next(dest []driver.Value) error {
	if err := r.r.Next(r.buf); err != nil {
		if err == io.EOF {
			return io.EOF
		}
		return convertErr(err)
	}
	for i, v := range r.buf {
		dest[i] = v
	}
	return nil
}

// ColumnTypeDatabaseTypeName implements
// driver.RowsColumnTypeDatabaseTypeName. It returns the declared column
// type, or an empty string for expressions.
func (r *rows) ColumnTypeDatabaseTypeName(index int) string {
	types := r.r.DeclTypes()
	if index < 0 || index >= len(types) {
		return ""
	}
	return types[index]
}
