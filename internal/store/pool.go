package store

import (
	"context"
	"database/sql/driver"
	"io"
	"runtime"
	"sync"

	"github.com/tpyle/msql/internal/command"
)

// connPool is a pool of read connections held as raw driver connections
// (see conn) rather than through database/sql.
//
// The rows a program reads already pass through database/sql once, on their
// way from this module's driver to the program. Reading them from SQLite
// through a second database/sql would convert every value twice and take
// its locks for every row. Holding the driver connections directly lets a
// result set hand each column straight from SQLite to the program's
// destination (see Rows.ScanColumn).
//
// Like database/sql, the pool opens a connection whenever none is idle, so
// the number of concurrent readers is not limited. It keeps one idle
// connection per CPU: enough that parallel readers do not open and close
// connections all the time, which costs far more than a query.
//
// The pool counts the connections that exist or are being opened, and
// closes drained once it has been closed and the last of them is gone.
// Only then may the database files be deleted: a connection opens the
// write-ahead log on its first query, and SQLite looks the database file
// up by name to do so.
type connPool struct {
	drv     driver.Driver
	dsn     string
	maxIdle int
	drained chan struct{}

	mu     sync.Mutex
	idle   []*conn
	live   int
	closed bool
}

func newConnPool(drv driver.Driver, dsn string) *connPool {
	return &connPool{drv: drv, dsn: dsn, maxIdle: max(4, runtime.GOMAXPROCS(0)), drained: make(chan struct{})}
}

// gone records that n connections no longer exist. The caller holds mu.
func (p *connPool) gone(n int) {
	p.live -= n
	if p.closed && p.live == 0 {
		select {
		case <-p.drained:
		default:
			close(p.drained)
		}
	}
}

// get returns an idle connection or opens a new one.
func (p *connPool) get() (*conn, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, ErrClosed
	}
	if n := len(p.idle); n > 0 {
		c := p.idle[n-1]
		p.idle = p.idle[:n-1]
		p.mu.Unlock()
		return c, nil
	}
	p.live++
	p.mu.Unlock()
	c, err := openConn(p.drv, p.dsn, readStmtCache)
	if err != nil {
		p.mu.Lock()
		p.gone(1)
		p.mu.Unlock()
		return nil, err
	}
	return c, nil
}

// put returns a connection to the pool. A connection that is not known to
// be in a clean state is closed instead.
func (p *connPool) put(c *conn, healthy bool) {
	p.mu.Lock()
	if healthy && !p.closed && len(p.idle) < p.maxIdle {
		p.idle = append(p.idle, c)
		p.mu.Unlock()
		return
	}
	p.mu.Unlock()
	_ = c.close()
	p.mu.Lock()
	p.gone(1)
	p.mu.Unlock()
}

// close closes the idle connections. Connections in use are closed when
// they are returned; drained is closed after the last one.
func (p *connPool) close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	idle := p.idle
	p.idle, p.closed = nil, true
	p.mu.Unlock()
	for _, c := range idle {
		_ = c.close()
	}
	p.mu.Lock()
	p.gone(len(idle))
	p.mu.Unlock()
}

func namedArgs(stmt command.Statement) []driver.NamedValue {
	if len(stmt.Args) == 0 {
		return nil
	}
	args := make([]driver.NamedValue, len(stmt.Args))
	for i, a := range stmt.Args {
		args[i] = driver.NamedValue{Name: a.Name, Ordinal: i + 1, Value: a.Value.Any()}
	}
	return args
}

// queryConn runs a statement on a connection. release is called once when
// the result set is closed.
func queryConn(ctx context.Context, c *conn, stmt command.Statement, release func(healthy bool)) (*Rows, error) {
	dr, err := c.query(ctx, stmt.SQL, namedArgs(stmt))
	if err != nil {
		release(true)
		return nil, toError(err)
	}
	r := &Rows{ctx: ctx, rows: dr, cols: dr.Columns(), release: release}
	r.scanner, _ = dr.(driver.RowsColumnScanner)
	r.types = make([]string, len(r.cols))
	if tn, ok := dr.(driver.RowsColumnTypeDatabaseTypeName); ok {
		for i := range r.types {
			r.types[i] = tn.ColumnTypeDatabaseTypeName(i)
		}
	}
	return r, nil
}

// Rows streams a result set from the local database.
type Rows struct {
	ctx     context.Context
	rows    driver.Rows
	scanner driver.RowsColumnScanner
	cols    []string
	types   []string
	vals    []driver.Value
	release func(healthy bool)
	closed  bool
}

// Columns returns the column names.
func (r *Rows) Columns() []string { return r.cols }

// DeclTypes returns the declared type of each column, or an empty string
// when the column is an expression.
func (r *Rows) DeclTypes() []string { return r.types }

// Next copies the next row into dest. It returns io.EOF after the last row.
func (r *Rows) Next(dest []any) error {
	if r.vals == nil {
		r.vals = make([]driver.Value, len(r.cols))
	}
	if err := r.rows.Next(r.vals); err != nil {
		return rowErr(err)
	}
	for i, v := range r.vals {
		dest[i] = v
	}
	return nil
}

// CanScan reports whether NextRow and ScanColumn are available.
func (r *Rows) CanScan() bool { return r.scanner != nil }

// NextRow advances to the next row without reading its columns. It returns
// io.EOF after the last row. It may only be used when CanScan is true, and
// not together with Next.
func (r *Rows) NextRow() error { return rowErr(r.scanner.NextRow()) }

// ScanColumn stores the column at index of the current row in the value
// dest points to, converting it as database/sql would. Storing directly
// into the destination avoids boxing every value on its way to the caller.
func (r *Rows) ScanColumn(scanCtx driver.ScanContext, index int, dest any) error {
	return rowErr(r.scanner.ScanColumn(scanCtx, index, dest))
}

func rowErr(err error) error {
	if err == nil || err == io.EOF {
		return err
	}
	return toError(err)
}

// Close releases the result set. It is safe to call more than once.
func (r *Rows) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	err := r.rows.Close()
	r.release(err == nil)
	return asErr(err)
}

// Buffer drains the result set into memory and closes it.
func (r *Rows) Buffer() (*command.Rows, error) {
	defer func() { _ = r.Close() }()
	out := &command.Rows{Columns: r.cols, DeclTypes: r.types}
	row := make([]any, len(r.cols))
	for n := 0; ; n++ {
		// Nothing else watches the context while rows are drained here.
		if n&63 == 63 {
			if err := r.ctx.Err(); err != nil {
				return nil, toError(err)
			}
		}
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
