package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/tpyle/msql/internal/command"
)

func testConn(t *testing.T, cacheSize int) *conn {
	t.Helper()
	s := open(t)
	h, err := s.handles()
	if err != nil {
		t.Fatal(err)
	}
	c, err := openConn(h.aux.Driver(), dsn(filepath.Join(t.TempDir(), "db.sqlite"), false), cacheSize)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.close() })
	return c
}

func TestStatementCache(t *testing.T) {
	ctx := context.Background()
	c := testConn(t, 3)
	if err := c.run(ctx, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatal(err)
	}
	if len(c.stmts) != 0 {
		t.Fatal("schema changes are not kept prepared")
	}
	insert := stmt("INSERT INTO t(v) VALUES(?)", "a")
	for i := 1; i <= 3; i++ {
		res, err := c.execStmt(ctx, insert)
		if err != nil || res.LastInsertID != int64(i) || res.RowsAffected != 1 {
			t.Fatalf("insert %d: %+v %v", i, res, err)
		}
	}
	if len(c.stmts) != 1 || c.lru.Len() != 1 {
		t.Fatalf("cached %d statements", len(c.stmts))
	}
	// The least recently used statement makes room for a new one.
	for _, q := range []string{"SELECT 1", "SELECT 2"} {
		if _, err := c.bufferStmt(ctx, stmt(q)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.execStmt(ctx, insert); err != nil { // insert is the most recent again
		t.Fatal(err)
	}
	if _, err := c.bufferStmt(ctx, stmt("SELECT 3")); err != nil {
		t.Fatal(err)
	}
	if len(c.stmts) != 3 || c.lru.Len() != 3 || c.stmts["SELECT 1"] != nil || c.stmts[insert.SQL] == nil {
		t.Fatalf("cache: %d entries, %v", len(c.stmts), c.stmts)
	}
	// A statement that fails stays usable.
	if err := c.run(ctx, "CREATE UNIQUE INDEX tv ON t(v)"); err == nil {
		t.Fatal("expected the duplicate values to be rejected")
	}
	if err := c.run(ctx, "DELETE FROM t"); err != nil {
		t.Fatal(err)
	}
	if err := c.run(ctx, "CREATE UNIQUE INDEX tv ON t(v)"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.execStmt(ctx, insert); err != nil {
		t.Fatal(err)
	}
	if _, err := c.execStmt(ctx, insert); err == nil {
		t.Fatal("expected a unique violation")
	}
	if err := c.run(ctx, "DELETE FROM t"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.execStmt(ctx, insert); err != nil {
		t.Fatalf("after a failure: %v", err)
	}
	// Statements that cannot be prepared are reported, not cached.
	if _, err := c.execStmt(ctx, stmt("INSERT INTO missing VALUES(1)")); err == nil {
		t.Fatal("expected an error")
	}
	if c.stmts["INSERT INTO missing VALUES(1)"] != nil {
		t.Fatal("a statement that failed to compile was cached")
	}
}

func TestStatementCacheDisabled(t *testing.T) {
	ctx := context.Background()
	c := testConn(t, 0)
	if err := c.run(ctx, "CREATE TABLE t(id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.execStmt(ctx, stmt("INSERT INTO t VALUES(1)")); err != nil {
		t.Fatal(err)
	}
	rows, err := c.bufferStmt(ctx, stmt("SELECT id FROM t"))
	if err != nil || len(rows.Data) != 1 || len(c.stmts) != 0 {
		t.Fatalf("rows %v, err %v, cached %d", rows, err, len(c.stmts))
	}
}

// TestCachedStatementsFollowSchema changes the schema under statements that
// a read connection and the write connection keep prepared.
func TestCachedStatementsFollowSchema(t *testing.T) {
	s := open(t)
	mustApply(t, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"))
	insert := stmt("INSERT INTO t(v) VALUES(?)", "a")
	mustApply(t, s, insert)
	read := func() ([]string, [][]any) {
		t.Helper()
		rows, err := s.Query(context.Background(), stmt("SELECT * FROM t ORDER BY id"))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rows.Close() }()
		var out [][]any
		for {
			row := make([]any, len(rows.Columns()))
			if err := rows.Next(row); err == io.EOF {
				return rows.Columns(), out
			} else if err != nil {
				t.Fatal(err)
			}
			out = append(out, row)
		}
	}
	if cols, data := read(); len(cols) != 2 || len(data) != 1 {
		t.Fatalf("before: %v %v", cols, data)
	}
	mustApply(t, s, stmt("ALTER TABLE t ADD COLUMN extra INTEGER DEFAULT 7"))
	mustApply(t, s, insert)
	cols, data := read()
	if fmt.Sprint(cols) != "[id v extra]" || fmt.Sprint(data) != "[[1 a 7] [2 a 7]]" {
		t.Fatalf("after adding a column: %v %v", cols, data)
	}
	mustApply(t, s, stmt("DROP TABLE t"))
	if resp := s.Apply(batchOf(insert)); resp.Err == nil {
		t.Fatal("expected an error for the dropped table")
	}
	if _, err := s.Query(context.Background(), stmt("SELECT * FROM t ORDER BY id")); err == nil {
		t.Fatal("expected an error for the dropped table")
	}
	mustApply(t, s, stmt("CREATE TABLE t(v TEXT, id INTEGER PRIMARY KEY)"))
	mustApply(t, s, insert)
	if cols, data := read(); fmt.Sprint(cols) != "[v id]" || fmt.Sprint(data) != "[[a 1]]" {
		t.Fatalf("after recreating the table: %v %v", cols, data)
	}
}

func TestWriter(t *testing.T) {
	ctx := context.Background()
	w := newWriter(testConn(t, 4))
	c, err := w.acquire(ctx)
	if err != nil || c == nil {
		t.Fatal(err)
	}
	// A second user waits, and gives up with its context.
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if _, err := w.acquire(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	got := make(chan error, 1)
	go func() {
		_, err := w.acquire(ctx)
		got <- err
	}()
	select {
	case err := <-got:
		t.Fatalf("acquired a connection that is in use: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	w.release()
	if err := <-got; err != nil {
		t.Fatal(err)
	}
	// Closing does not wait for the current user, who can finish its work.
	w.close()
	w.close()
	if err := c.run(ctx, "CREATE TABLE t(id)"); err != nil {
		t.Fatalf("the connection must stay open until it is released: %v", err)
	}
	w.release()
	if _, err := w.acquire(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
	if err := c.run(ctx, "CREATE TABLE u(id)"); err == nil {
		t.Fatal("the connection should be closed")
	}
}

func TestSessionOutlivesClose(t *testing.T) {
	s := open(t)
	mustApply(t, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY)"))
	sess, err := s.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close waited for an open session")
	}
	if _, err := sess.Exec(context.Background(), stmt("INSERT INTO t VALUES(1)")); err != nil {
		t.Fatalf("session after close: %v", err)
	}
	if err := sess.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Begin(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
	if resp := s.Apply(batchOf(stmt("INSERT INTO t VALUES(2)"))); resp.Err == nil || resp.Err.Kind != command.ErrClosed {
		t.Fatalf("got %v", resp.Err)
	}
}

func TestBeginHonoursContext(t *testing.T) {
	s := open(t)
	sess, err := s.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sess.Rollback() }()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err = s.Begin(ctx)
	var ce *command.Error
	if !errors.As(err, &ce) || ce.Kind != command.ErrTimeout {
		t.Fatalf("got %v", err)
	}
}
