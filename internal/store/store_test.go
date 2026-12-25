package store

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tpyle/msql/internal/command"
)

func stmt(sql string, args ...any) command.Statement {
	s := command.Statement{SQL: sql}
	for _, a := range args {
		v, err := command.ToValue(a)
		if err != nil {
			panic(err)
		}
		s.Args = append(s.Args, command.Arg{Value: v})
	}
	return s
}

func qstmt(sql string, args ...any) command.Statement {
	s := stmt(sql, args...)
	s.Query = true
	return s
}

func open(t testing.TB) *Store {
	t.Helper()
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func mustApply(t testing.TB, s *Store, stmts ...command.Statement) *command.Response {
	t.Helper()
	resp := s.Apply(&command.Batch{Statements: stmts})
	if resp.Err != nil {
		t.Fatalf("apply: %v", resp.Err)
	}
	return resp
}

func queryAll(t testing.TB, s *Store, sql string, args ...any) [][]any {
	t.Helper()
	rows, err := s.Query(context.Background(), stmt(sql, args...))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var out [][]any
	for {
		row := make([]any, len(rows.Columns()))
		err := rows.Next(row)
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, row)
	}
}

func TestApplyAndQuery(t *testing.T) {
	s := open(t)
	when := time.Date(2026, 12, 24, 1, 2, 3, 0, time.UTC)
	resp := mustApply(t, s,
		stmt("CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT, score REAL, data BLOB, ok BOOLEAN, at DATETIME)"),
		stmt("INSERT INTO t(name, score, data, ok, at) VALUES(?, ?, ?, ?, ?)", "a", 1.5, []byte{1, 2}, true, when),
		stmt("INSERT INTO t(name) VALUES(?)", nil),
		qstmt("SELECT count(*) FROM t"),
	)
	if got := resp.Results[2].Result; got.LastInsertID != 2 || got.RowsAffected != 1 {
		t.Fatalf("result: %+v", got)
	}
	if got := resp.Results[3].Rows.Data[0][0].Any(); got != int64(2) {
		t.Fatalf("count: %v", got)
	}

	rows, err := s.Query(context.Background(), stmt("SELECT id, name, score, data, ok, at FROM t ORDER BY id"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	if cols := rows.Columns(); len(cols) != 6 || cols[1] != "name" {
		t.Fatalf("columns: %v", cols)
	}
	if types := rows.DeclTypes(); types[0] != "INTEGER" || types[5] != "DATETIME" {
		t.Fatalf("types: %v", types)
	}
	row := make([]any, 6)
	if err := rows.Next(row); err != nil {
		t.Fatal(err)
	}
	if row[0] != int64(1) || row[1] != "a" || row[2] != 1.5 || !bytes.Equal(row[3].([]byte), []byte{1, 2}) {
		t.Fatalf("row: %#v", row)
	}
	if at, ok := row[5].(time.Time); !ok || !at.Equal(when) {
		t.Fatalf("time: %#v", row[5])
	}
	if err := rows.Next(row); err != nil {
		t.Fatal(err)
	}
	if row[1] != nil {
		t.Fatalf("expected NULL, got %#v", row[1])
	}
	if err := rows.Next(row); err != io.EOF {
		t.Fatalf("expected EOF, got %v", err)
	}
}

func TestNamedArgs(t *testing.T) {
	s := open(t)
	v, _ := command.ToValue("x")
	mustApply(t, s,
		stmt("CREATE TABLE t(a TEXT)"),
		command.Statement{SQL: "INSERT INTO t VALUES(:val)", Args: []command.Arg{{Name: "val", Value: v}}},
	)
	if got := queryAll(t, s, "SELECT a FROM t"); got[0][0] != "x" {
		t.Fatalf("got %v", got)
	}
}

func TestApplyIsAtomic(t *testing.T) {
	s := open(t)
	mustApply(t, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY)"))
	resp := s.Apply(&command.Batch{Statements: []command.Statement{
		stmt("INSERT INTO t VALUES(1)"),
		stmt("INSERT INTO t VALUES(1)"),
	}})
	if resp.Err == nil || resp.Err.Kind != command.ErrSQL || resp.Err.Code == 0 {
		t.Fatalf("expected constraint error, got %+v", resp.Err)
	}
	if got := queryAll(t, s, "SELECT count(*) FROM t"); got[0][0] != int64(0) {
		t.Fatalf("batch was not rolled back: %v", got)
	}
	// The write connection must be usable again.
	mustApply(t, s, stmt("INSERT INTO t VALUES(1)"))
}

func TestForeignKeysEnforced(t *testing.T) {
	s := open(t)
	mustApply(t, s,
		stmt("CREATE TABLE p(id INTEGER PRIMARY KEY)"),
		stmt("CREATE TABLE c(p INTEGER REFERENCES p(id))"),
	)
	if resp := s.Apply(&command.Batch{Statements: []command.Statement{stmt("INSERT INTO c VALUES(9)")}}); resp.Err == nil {
		t.Fatal("expected foreign key violation")
	}
}

func TestQueryRejectsWrites(t *testing.T) {
	s := open(t)
	mustApply(t, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY)"))
	_, err := s.Query(context.Background(), stmt("INSERT INTO t VALUES(1) RETURNING id"))
	if !IsReadOnly(err) {
		t.Fatalf("expected read-only error, got %v", err)
	}
	if got := queryAll(t, s, "SELECT count(*) FROM t"); got[0][0] != int64(0) {
		t.Fatal("rejected write changed the database")
	}
	if _, err := s.Query(context.Background(), stmt("SELECT nope")); err == nil || IsReadOnly(err) {
		t.Fatalf("expected plain SQL error, got %v", err)
	}
}

func TestSession(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	mustApply(t, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"))

	sess, err := s.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	res, err := sess.Exec(ctx, stmt("INSERT INTO t(v) VALUES(?)", "a"))
	if err != nil || res.LastInsertID != 1 {
		t.Fatalf("exec: %+v %v", res, err)
	}
	rows, wrote, err := sess.Query(ctx, stmt("SELECT v FROM t"), nil)
	if err != nil || wrote || len(rows.Data) != 1 {
		t.Fatalf("query: %+v wrote=%v err=%v", rows, wrote, err)
	}
	rows, wrote, err = sess.Query(ctx, stmt("INSERT INTO t(v) VALUES('b') RETURNING id"), func() *command.Error { return nil })
	if err != nil || !wrote || rows.Data[0][0].Any() != int64(2) {
		t.Fatalf("returning: %+v wrote=%v err=%v", rows, wrote, err)
	}
	if _, _, err := sess.Query(ctx, stmt("SELECT nope"), nil); err == nil {
		t.Fatal("expected error")
	}
	// A failed statement leaves the transaction usable.
	if _, err := sess.Exec(ctx, stmt("INSERT INTO t(id) VALUES(1)")); err == nil {
		t.Fatal("expected constraint error")
	}
	if _, err := sess.Exec(ctx, stmt("INSERT INTO t(v) VALUES('c')")); err != nil {
		t.Fatal(err)
	}
	// Uncommitted writes are invisible to other readers.
	if got := queryAll(t, s, "SELECT count(*) FROM t"); got[0][0] != int64(0) {
		t.Fatalf("dirty read: %v", got)
	}
	if err := sess.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := sess.Rollback(); err != nil {
		t.Fatal("second rollback must be a no-op")
	}
	if _, err := sess.Exec(ctx, stmt("SELECT 1")); !command.IsKind(err, command.ErrTxDone) {
		t.Fatalf("got %v", err)
	}
	if _, _, err := sess.Query(ctx, stmt("SELECT 1"), nil); !command.IsKind(err, command.ErrTxDone) {
		t.Fatalf("got %v", err)
	}
	if got := queryAll(t, s, "SELECT count(*) FROM t"); got[0][0] != int64(0) {
		t.Fatalf("rollback failed: %v", got)
	}
}

func TestSessionQueryWriteVeto(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	mustApply(t, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY)"))
	sess, err := s.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sess.Rollback() }()
	veto := command.Errorf(command.ErrNondeterministic, "no")
	_, _, err = sess.Query(ctx, stmt("INSERT INTO t VALUES(1) RETURNING id"), func() *command.Error { return veto })
	if !command.IsKind(err, command.ErrNondeterministic) {
		t.Fatalf("got %v", err)
	}
	rows, _, err := sess.Query(ctx, stmt("SELECT count(*) FROM t"), nil)
	if err != nil || rows.Data[0][0].Any() != int64(0) {
		t.Fatalf("vetoed write ran: %+v %v", rows, err)
	}
}

// TestSessionEndsWhenDatabaseRollsBack covers statements that make SQLite
// abandon the whole transaction rather than only the failing statement.
func TestSessionEndsWhenDatabaseRollsBack(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	mustApply(t, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY)"), stmt("INSERT INTO t VALUES(1)"))
	for name, run := range map[string]func(*Session) error{
		"exec": func(sess *Session) error {
			_, err := sess.Exec(ctx, stmt("INSERT OR ROLLBACK INTO t VALUES(1)"))
			return err
		},
		"query": func(sess *Session) error {
			_, _, err := sess.Query(ctx, stmt("INSERT OR ROLLBACK INTO t VALUES(1) RETURNING id"), nil)
			return err
		},
	} {
		sess, err := s.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sess.Exec(ctx, stmt("INSERT INTO t VALUES(2)")); err != nil {
			t.Fatal(err)
		}
		if err := run(sess); !command.IsKind(err, command.ErrSQL) {
			t.Fatalf("%s: got %v", name, err)
		}
		if !sess.Done() {
			t.Fatalf("%s: session must end after an automatic rollback", name)
		}
		if _, err := sess.Exec(ctx, stmt("INSERT INTO t VALUES(3)")); !command.IsKind(err, command.ErrTxDone) {
			t.Fatalf("%s: got %v", name, err)
		}
		if got := queryAll(t, s, "SELECT count(*) FROM t"); got[0][0] != int64(1) {
			t.Fatalf("%s: writes leaked outside the transaction: %v", name, got)
		}
	}
	// A batch using the same construct is rolled back as a whole.
	resp := s.Apply(&command.Batch{Statements: []command.Statement{
		stmt("INSERT INTO t VALUES(2)"), stmt("INSERT OR ROLLBACK INTO t VALUES(1)"), stmt("INSERT INTO t VALUES(3)"),
	}})
	if resp.Err == nil {
		t.Fatal("expected error")
	}
	if got := queryAll(t, s, "SELECT count(*) FROM t"); got[0][0] != int64(1) {
		t.Fatalf("batch leaked writes: %v", got)
	}
	mustApply(t, s, stmt("INSERT INTO t VALUES(4)"))
}

func TestSessionBlocksApply(t *testing.T) {
	s := open(t)
	mustApply(t, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY)"))
	sess, err := s.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan *command.Response, 1)
	go func() {
		done <- s.Apply(&command.Batch{Statements: []command.Statement{stmt("INSERT INTO t VALUES(1)")}})
	}()
	select {
	case <-done:
		t.Fatal("apply must wait for the open session")
	case <-time.After(100 * time.Millisecond):
	}
	_ = sess.Rollback()
	if resp := <-done; resp.Err != nil {
		t.Fatal(resp.Err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	sess, _ = s.Begin(context.Background())
	defer func() { _ = sess.Rollback() }()
	if _, err := s.Begin(ctx); !command.IsKind(err, command.ErrTimeout) {
		t.Fatalf("expected timeout, got %v", err)
	}
}

func TestReadSession(t *testing.T) {
	s := open(t)
	ctx := context.Background()
	mustApply(t, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY)"), stmt("INSERT INTO t VALUES(1)"))
	rs, err := s.BeginRead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := rs.Query(ctx, stmt("SELECT count(*) FROM t"))
	if err != nil || rows.Data[0][0].Any() != int64(1) {
		t.Fatalf("%+v %v", rows, err)
	}
	mustApply(t, s, stmt("INSERT INTO t VALUES(2)"))
	// The read transaction keeps its snapshot.
	rows, err = rs.Query(ctx, stmt("SELECT count(*) FROM t"))
	if err != nil || rows.Data[0][0].Any() != int64(1) {
		t.Fatalf("snapshot isolation violated: %+v %v", rows, err)
	}
	if _, err := rs.Query(ctx, stmt("INSERT INTO t VALUES(3)")); !IsReadOnly(err) {
		t.Fatalf("got %v", err)
	}
	if err := rs.End(); err != nil {
		t.Fatal(err)
	}
	if err := rs.End(); err != nil {
		t.Fatal(err)
	}
	if _, err := rs.Query(ctx, stmt("SELECT 1")); !command.IsKind(err, command.ErrTxDone) {
		t.Fatalf("got %v", err)
	}
}

func TestSnapshotRestore(t *testing.T) {
	src := open(t)
	mustApply(t, src, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"), stmt("INSERT INTO t(v) VALUES('a')"))

	// An open session's writes must not leak into the snapshot.
	sess, err := src.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Exec(context.Background(), stmt("INSERT INTO t(v) VALUES('dirty')")); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "snap")
	if err := src.Snapshot(path); err != nil {
		t.Fatal(err)
	}
	_ = sess.Rollback()

	dst := open(t)
	mustApply(t, dst, stmt("CREATE TABLE other(x)"))
	// A result set opened before the restore keeps working.
	before, err := dst.Query(context.Background(), stmt("SELECT name FROM sqlite_master"))
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if err := dst.Restore(f); err != nil {
		t.Fatal(err)
	}
	row := make([]any, 1)
	if err := before.Next(row); err != nil || row[0] != "other" {
		t.Fatalf("old result set: %v %v", row, err)
	}
	_ = before.Close()

	if got := queryAll(t, dst, "SELECT v FROM t"); len(got) != 1 || got[0][0] != "a" {
		t.Fatalf("restored contents: %v", got)
	}
	if got := queryAll(t, dst, "SELECT count(*) FROM sqlite_master WHERE name = 'other'"); got[0][0] != int64(0) {
		t.Fatal("restore must replace previous contents")
	}
	mustApply(t, dst, stmt("INSERT INTO t(v) VALUES('b')"))
}

func TestOpenDiscardsOldData(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustApply(t, s, stmt("CREATE TABLE t(id)"))
	// Simulate a crash: leave the files behind.
	s.mu.Lock()
	_ = s.h.write.Close()
	_ = s.h.read.Close()
	_ = s.h.aux.Close()
	s.closed = true
	s.mu.Unlock()

	s2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s2.Close() }()
	if got := queryAll(t, s2, "SELECT count(*) FROM sqlite_master"); got[0][0] != int64(0) {
		t.Fatal("expected an empty database")
	}
}

func TestClosed(t *testing.T) {
	s := open(t)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := s.Query(ctx, stmt("SELECT 1")); !command.IsKind(err, command.ErrClosed) {
		t.Fatalf("got %v", err)
	}
	if _, err := s.Begin(ctx); !command.IsKind(err, command.ErrClosed) {
		t.Fatalf("got %v", err)
	}
	if _, err := s.BeginRead(ctx); !command.IsKind(err, command.ErrClosed) {
		t.Fatalf("got %v", err)
	}
	if resp := s.Apply(&command.Batch{}); resp.Err == nil {
		t.Fatal("expected error")
	}
	if err := s.Snapshot(filepath.Join(t.TempDir(), "x")); err == nil {
		t.Fatal("expected error")
	}
	if err := s.Restore(bytes.NewReader(nil)); err == nil {
		t.Fatal("expected error")
	}
	entries, _ := os.ReadDir(s.dir)
	if len(entries) != 0 {
		t.Fatalf("close must delete database files, found %d", len(entries))
	}
}

func TestConcurrentReadersAndWriter(t *testing.T) {
	s := open(t)
	mustApply(t, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)"))
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if resp := s.Apply(&command.Batch{Statements: []command.Statement{stmt("INSERT INTO t(v) VALUES(?)", int64(i))}}); resp.Err != nil {
					t.Error(resp.Err)
					return
				}
			}
		}()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				rows, err := s.Query(context.Background(), stmt("SELECT count(*) FROM t"))
				if err != nil {
					t.Error(err)
					return
				}
				_ = rows.Close()
			}
		}()
	}
	wg.Wait()
	if got := queryAll(t, s, "SELECT count(*) FROM t"); got[0][0] != int64(200) {
		t.Fatalf("got %v", got)
	}
}

func BenchmarkApply(b *testing.B) {
	s := open(b)
	mustApply(b, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"))
	batch := &command.Batch{Statements: []command.Statement{stmt("INSERT INTO t(v) VALUES(?)", "value")}}
	for b.Loop() {
		if resp := s.Apply(batch); resp.Err != nil {
			b.Fatal(resp.Err)
		}
	}
}

func BenchmarkQuery(b *testing.B) {
	s := open(b)
	mustApply(b, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"), stmt("INSERT INTO t(v) VALUES('x')"))
	q := stmt("SELECT v FROM t WHERE id = ?", int64(1))
	row := make([]any, 1)
	for b.Loop() {
		rows, err := s.Query(context.Background(), q)
		if err != nil {
			b.Fatal(err)
		}
		_ = rows.Next(row)
		_ = rows.Close()
	}
}

func TestStandalone(t *testing.T) {
	yes := []string{
		"INSERT INTO t VALUES(1)",
		"  \n\tinsert into t values(1);  \n",
		"UPDATE t SET a = 1",
		"delete from t",
		"REPLACE INTO t VALUES(1)",
		"INSERT OR ROLLBACK INTO t VALUES(1)",
	}
	no := []string{
		"",
		"SAVEPOINT s",
		"RELEASE s",
		"CREATE TABLE t(a)",
		"INSERT INTO t VALUES(1); INSERT INTO t VALUES(2)",
		"INSERT INTO t VALUES(';')", // a semicolon anywhere is treated with suspicion
		"/* c */ INSERT INTO t VALUES(1)",
		"INSERTED",
		"WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x",
		"SELECT 1",
	}
	for _, sql := range yes {
		if !standalone(sql) {
			t.Errorf("%q should be standalone", sql)
		}
	}
	for _, sql := range no {
		if standalone(sql) {
			t.Errorf("%q should not be standalone", sql)
		}
	}
}

// TestApplyStandaloneMatchesTransaction checks that a single statement
// behaves the same with and without an enclosing transaction: results,
// errors, atomicity, and the state the write connection is left in.
func TestApplyStandaloneMatchesTransaction(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	one := func(sql string, query bool, args ...any) *command.Response {
		st := command.Statement{SQL: sql, Query: query}
		for _, a := range args {
			v, err := command.ToValue(a)
			if err != nil {
				t.Fatal(err)
			}
			st.Args = append(st.Args, command.Arg{Value: v})
		}
		return s.Apply(&command.Batch{Statements: []command.Statement{st}})
	}
	if r := one("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT UNIQUE)", false); r.Err != nil {
		t.Fatal(r.Err)
	}
	r := one("INSERT INTO t(v) VALUES(?)", false, "a")
	if r.Err != nil || r.Results[0].Result.LastInsertID != 1 || r.Results[0].Result.RowsAffected != 1 {
		t.Fatalf("insert: %+v", r)
	}
	r = one("INSERT INTO t(v) VALUES(?) RETURNING id, v", true, "b")
	if r.Err != nil || len(r.Results[0].Rows.Data) != 1 || r.Results[0].Rows.Data[0][0].I != 2 {
		t.Fatalf("returning: %+v", r)
	}
	// A failing multi-row statement changes nothing, including with the
	// conflict clause that rolls back the enclosing transaction.
	for _, sql := range []string{
		"INSERT INTO t(v) VALUES('c'), ('a')",
		"INSERT OR ROLLBACK INTO t(v) VALUES('c'), ('a')",
		"INSERT OR ROLLBACK INTO t(v) VALUES('c'), ('a') RETURNING id",
	} {
		r = one(sql, strings.Contains(sql, "RETURNING"))
		if r.Err == nil || r.Err.Kind != command.ErrSQL || r.Err.Code&0xff != 19 {
			t.Fatalf("%s: %+v", sql, r.Err)
		}
	}
	r = one("UPDATE t SET v = v || '!' WHERE id > ?", false, int64(0))
	if r.Err != nil || r.Results[0].Result.RowsAffected != 2 {
		t.Fatalf("update: %+v", r)
	}
	// The connection is still in autocommit mode: a multi-statement batch
	// can open its transaction, and a session too.
	r = s.Apply(&command.Batch{Statements: []command.Statement{{SQL: "INSERT INTO t(v) VALUES('x')"}, {SQL: "DELETE FROM t WHERE v = 'x'"}}})
	if r.Err != nil {
		t.Fatal(r.Err)
	}
	sess, err := s.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := sess.Rollback(); err != nil {
		t.Fatal(err)
	}
	rows, err := s.Query(context.Background(), command.Statement{SQL: "SELECT group_concat(v, ',') FROM (SELECT v FROM t ORDER BY id)"})
	if err != nil {
		t.Fatal(err)
	}
	buf, err := rows.Buffer()
	if err != nil || buf.Data[0][0].S != "a!,b!" {
		t.Fatalf("final state: %+v, %v", buf, err)
	}
}
