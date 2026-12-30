package msql

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tpyle/msql/discovery"
	"github.com/tpyle/msql/internal/cluster"
	"github.com/tpyle/msql/internal/command"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// testOpts returns options for a fast in-memory node on loopback.
func testOpts(id string, extra ...Option) []Option {
	return append([]Option{
		WithNodeID(id),
		WithInMemory(),
		WithBindAddr("127.0.0.1:0"),
		WithSharedSecret("test"),
		WithLogger(quiet),
		WithHeartbeatTimeout(150 * time.Millisecond),
		WithElectionTimeout(150 * time.Millisecond),
		WithJoinTimeout(20 * time.Second),
	}, extra...)
}

func open(t testing.TB, opts ...Option) *Node {
	t.Helper()
	n, err := Open(opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	return n
}

func testCtx(t testing.TB) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// openCluster starts size nodes; the first bootstraps and the rest join it.
func openCluster(t testing.TB, size int, extra ...Option) []*Node {
	t.Helper()
	first := open(t, testOpts("n0", append(extra, WithBootstrap())...)...)
	if err := first.WaitForLeader(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	nodes := []*Node{first}
	for i := 1; i < size; i++ {
		nodes = append(nodes, open(t, testOpts(fmt.Sprintf("n%d", i), append(extra, WithJoin(first.Addr()))...)...))
	}
	return nodes
}

func follower(t testing.TB, nodes []*Node) *Node {
	t.Helper()
	for _, n := range nodes {
		if !n.IsLeader() {
			return n
		}
	}
	t.Fatal("no follower")
	return nil
}

func mustExec(t testing.TB, db *sql.DB, query string, args ...any) sql.Result {
	t.Helper()
	res, err := db.ExecContext(testCtx(t), query, args...)
	if err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
	return res
}

func scanInt(t testing.TB, ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, query string, args ...any) int {
	t.Helper()
	var v int
	if err := q.QueryRowContext(ctx, query, args...).Scan(&v); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return v
}

func linear(t testing.TB) context.Context { return WithConsistency(testCtx(t), ReadLinearizable) }

func TestOpenValidation(t *testing.T) {
	cases := map[string][]Option{
		"no data dir":        {WithNodeID("a"), WithBindAddr("127.0.0.1:0"), WithBootstrap(), WithLogger(quiet)},
		"nothing to join":    {WithNodeID("a"), WithInMemory(), WithBindAddr("127.0.0.1:0"), WithLogger(quiet)},
		"bad migration":      testOpts("a", WithBootstrap(), WithMigrations(Migration{Version: 0, SQL: "x"})),
		"duplicate version":  testOpts("a", WithBootstrap(), WithMigrations(Migration{Version: 1, SQL: "x"}, Migration{Version: 1, SQL: "y"})),
		"empty migration":    testOpts("a", WithBootstrap(), WithMigrations(Migration{Version: 1, SQL: "  "})),
		"failing migration":  testOpts("a", WithBootstrap(), WithMigrations(Migration{Version: 1, SQL: "CREATE NONSENSE"})),
		"election too short": testOpts("a", WithBootstrap(), WithElectionTimeout(time.Millisecond)),
	}
	for name, opts := range cases {
		if n, err := Open(opts...); err == nil {
			_ = n.Close()
			t.Errorf("%s: expected error", name)
		}
	}
	// A nil option is ignored and the host name is the default ID.
	n := open(t, nil, WithInMemory(), WithBindAddr("127.0.0.1:0"), WithBootstrap(), WithLogger(quiet))
	if n.ID() == "" {
		t.Fatal("expected a default node ID")
	}
}

func TestSingleNodeSQL(t *testing.T) {
	n := openCluster(t, 1)[0]
	db := n.DB()
	ctx := testCtx(t)
	if err := db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, `CREATE TABLE items(
		id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE, price REAL, data BLOB, active BOOLEAN, created DATETIME)`)
	created := time.Date(2026, 12, 24, 8, 0, 0, 0, time.UTC)
	res := mustExec(t, db, "INSERT INTO items(name, price, data, active, created) VALUES(?, ?, ?, ?, ?)",
		"widget", 9.5, []byte{1, 2, 3}, true, created)
	if id, _ := res.LastInsertId(); id != 1 {
		t.Fatalf("last insert id: %d", id)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("rows affected: %d", n)
	}
	mustExec(t, db, "INSERT INTO items(name) VALUES(:name)", sql.Named("name", "gadget"))

	var (
		name   string
		price  sql.NullFloat64
		data   []byte
		active sql.NullBool
		at     sql.NullTime
	)
	err := db.QueryRowContext(ctx, "SELECT name, price, data, active, created FROM items WHERE id = ?", 1).
		Scan(&name, &price, &data, &active, &at)
	if err != nil {
		t.Fatal(err)
	}
	if name != "widget" || price.Float64 != 9.5 || len(data) != 3 || !active.Bool || !at.Time.Equal(created) {
		t.Fatalf("row: %q %v %v %v %v", name, price, data, active, at)
	}
	err = db.QueryRowContext(ctx, "SELECT price, created FROM items WHERE name = 'gadget'").Scan(&price, &at)
	if err != nil || price.Valid || at.Valid {
		t.Fatalf("expected NULLs: %v %v %v", price, at, err)
	}

	rows, err := db.QueryContext(ctx, "SELECT id, name, price * 2 FROM items ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	cols, _ := rows.Columns()
	types, _ := rows.ColumnTypes()
	if len(cols) != 3 || types[0].DatabaseTypeName() != "INTEGER" || types[1].DatabaseTypeName() != "TEXT" || types[2].DatabaseTypeName() != "" {
		t.Fatalf("columns %v types %v %v %v", cols, types[0].DatabaseTypeName(), types[1].DatabaseTypeName(), types[2].DatabaseTypeName())
	}
	count := 0
	for rows.Next() {
		count++
	}
	if err := rows.Err(); err != nil || count != 2 {
		t.Fatalf("rows: %d %v", count, err)
	}
	_ = rows.Close()

	// Prepared statements.
	ins, err := db.PrepareContext(ctx, "INSERT INTO items(name) VALUES(?)")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ins.Close() }()
	for _, name := range []string{"a", "b"} {
		if _, err := ins.ExecContext(ctx, name); err != nil {
			t.Fatal(err)
		}
	}
	sel, err := db.Prepare("SELECT count(*) FROM items WHERE name IN (?, ?)")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sel.Close() }()
	var cnt int
	if err := sel.QueryRow("a", "b").Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("prepared query: %d %v", cnt, err)
	}

	// Several statements in one Exec are atomic.
	mustExec(t, db, "INSERT INTO items(name) VALUES('m1'); INSERT INTO items(name) VALUES('m2')")
	if _, err := db.ExecContext(ctx, "INSERT INTO items(name) VALUES('m3'); INSERT INTO items(name) VALUES('m1')"); err == nil {
		t.Fatal("expected constraint error")
	}
	if got := scanInt(t, ctx, db, "SELECT count(*) FROM items WHERE name = 'm3'"); got != 0 {
		t.Fatal("multi statement exec was not atomic")
	}

	// RETURNING through Query.
	var newID int
	if err := db.QueryRowContext(ctx, "INSERT INTO items(name) VALUES('r') RETURNING id").Scan(&newID); err != nil || newID == 0 {
		t.Fatalf("returning: %d %v", newID, err)
	}

	// Unsupported argument types are rejected by database/sql.
	if _, err := db.ExecContext(ctx, "INSERT INTO items(name) VALUES(?)", struct{}{}); err == nil {
		t.Fatal("expected error")
	}
}

func TestErrors(t *testing.T) {
	n := openCluster(t, 1)[0]
	db := n.DB()
	ctx := testCtx(t)
	mustExec(t, db, "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	mustExec(t, db, "INSERT INTO t VALUES(1)")

	_, err := db.ExecContext(ctx, "INSERT INTO t VALUES(1)")
	var sqlErr *SQLError
	if !errors.As(err, &sqlErr) || sqlErr.Code&0xff != CodeConstraint || sqlErr.Error() == "" {
		t.Fatalf("expected constraint SQLError, got %#v", err)
	}
	if _, err := db.QueryContext(ctx, "SELECT nope"); !errors.As(err, &sqlErr) {
		t.Fatalf("got %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO t VALUES(random())"); !errors.Is(err, ErrNondeterministic) {
		t.Fatalf("got %v", err)
	}
	if _, err := db.ExecContext(ctx, "PRAGMA foreign_keys = OFF"); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("got %v", err)
	}
	if _, err := db.ExecContext(ctx, "COMMIT"); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("got %v", err)
	}
	// Read-only pragmas work as queries.
	rows, err := db.QueryContext(ctx, "PRAGMA table_info(t)")
	if err != nil {
		t.Fatal(err)
	}
	_ = rows.Close()

	if _, err := n.Connector().Driver().Open("anything"); err == nil {
		t.Fatal("expected error")
	}
	other := sql.OpenDB(n.Connector())
	defer func() { _ = other.Close() }()
	if got := scanInt(t, ctx, other, "SELECT count(*) FROM t"); got != 1 {
		t.Fatalf("got %d", got)
	}

	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	if err := n.Leave(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := other.ExecContext(ctx, "INSERT INTO t VALUES(2)"); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
	if err := other.PingContext(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
	if _, err := other.BeginTx(ctx, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
}

func TestConvertErr(t *testing.T) {
	if convertErr(nil) != nil {
		t.Fatal("nil must stay nil")
	}
	plain := errors.New("x")
	if convertErr(plain) != plain {
		t.Fatal("foreign errors pass through")
	}
	if ReadLocal.String() != "local" || ReadLinearizable.String() != "linearizable" || ReadConsistency(9).String() != "unknown" {
		t.Fatal("consistency names")
	}
}

func TestClusterReplication(t *testing.T) {
	nodes := openCluster(t, 3)
	f := follower(t, nodes)
	mustExec(t, f.DB(), "CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT)")
	for i, n := range nodes {
		key := fmt.Sprintf("k%d", i)
		mustExec(t, n.DB(), "INSERT INTO kv VALUES(?, ?)", key, n.ID())
		// Read-your-writes on the writing node with the default local reads.
		var v string
		if err := n.DB().QueryRow("SELECT v FROM kv WHERE k = ?", key).Scan(&v); err != nil || v != n.ID() {
			t.Fatalf("%s: %q %v", n.ID(), v, err)
		}
	}
	for _, n := range nodes {
		if got := scanInt(t, linear(t), n.DB(), "SELECT count(*) FROM kv"); got != 3 {
			t.Fatalf("%s sees %d rows", n.ID(), got)
		}
	}
	members, err := f.Members()
	if err != nil || len(members) != 3 {
		t.Fatalf("members: %+v %v", members, err)
	}
	self := 0
	for _, m := range members {
		if m.Self {
			self++
			if m.ID != f.ID() || m.Addr != f.Addr() {
				t.Fatalf("self entry: %+v", m)
			}
		}
	}
	if self != 1 {
		t.Fatalf("members: %+v", members)
	}
	if id, addr := f.Leader(); id == "" || addr == "" {
		t.Fatal("expected a leader")
	}
}

func TestDefaultLinearizableOption(t *testing.T) {
	nodes := openCluster(t, 2, WithReadConsistency(ReadLinearizable))
	mustExec(t, nodes[0].DB(), "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	mustExec(t, nodes[0].DB(), "INSERT INTO t VALUES(1)")
	// No explicit consistency: the node default applies.
	if got := scanInt(t, testCtx(t), nodes[1].DB(), "SELECT count(*) FROM t"); got != 1 {
		t.Fatalf("got %d", got)
	}
	// And it can be relaxed per call.
	local := WithConsistency(testCtx(t), ReadLocal)
	var one int
	if err := nodes[1].DB().QueryRowContext(local, "SELECT 1").Scan(&one); err != nil {
		t.Fatal(err)
	}
}

func TestSQLTransactions(t *testing.T) {
	nodes := openCluster(t, 3)
	mustExec(t, nodes[0].DB(), "CREATE TABLE acct(id INTEGER PRIMARY KEY, balance INTEGER NOT NULL CHECK(balance >= 0))")
	mustExec(t, nodes[0].DB(), "INSERT INTO acct VALUES(1, 100), (2, 0)")

	for _, n := range nodes {
		db := n.DB()
		ctx := testCtx(t)
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		balance := scanInt(t, ctx, tx, "SELECT balance FROM acct WHERE id = 1")
		if _, err := tx.ExecContext(ctx, "UPDATE acct SET balance = ? WHERE id = 1", balance-10); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, "UPDATE acct SET balance = balance + 10 WHERE id = 2"); err != nil {
			t.Fatal(err)
		}
		if got := scanInt(t, ctx, tx, "SELECT balance FROM acct WHERE id = 1"); got != balance-10 {
			t.Fatalf("transaction does not see its own write: %d", got)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); !errors.Is(err, sql.ErrTxDone) {
			t.Fatalf("got %v", err)
		}
		// The committing node sees the result immediately.
		if got := scanInt(t, ctx, db, "SELECT balance FROM acct WHERE id = 1"); got != balance-10 {
			t.Fatalf("%s after commit: %d", n.ID(), got)
		}

		// Rollback.
		tx, err = db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM acct"); err != nil {
			t.Fatal(err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		// A failing statement keeps the transaction usable.
		tx, err = db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		var sqlErr *SQLError
		if _, err := tx.ExecContext(ctx, "UPDATE acct SET balance = -1 WHERE id = 1"); !errors.As(err, &sqlErr) {
			t.Fatalf("got %v", err)
		}
		if _, err := tx.ExecContext(ctx, "UPDATE acct SET balance = random()"); !errors.Is(err, ErrNondeterministic) {
			t.Fatalf("got %v", err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	if got := scanInt(t, linear(t), nodes[0].DB(), "SELECT balance FROM acct WHERE id = 2"); got != 30 {
		t.Fatalf("got %d", got)
	}
	if got := scanInt(t, linear(t), nodes[0].DB(), "SELECT sum(balance) FROM acct"); got != 100 {
		t.Fatalf("money was created or destroyed: %d", got)
	}
}

func TestTxContextCancelRollsBack(t *testing.T) {
	nodes := openCluster(t, 2)
	f := follower(t, nodes)
	mustExec(t, f.DB(), "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	ctx, cancel := context.WithCancel(testCtx(t))
	tx, err := f.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO t VALUES(1)"); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := tx.Commit(); err == nil {
		t.Fatal("commit must fail after cancellation")
	}
	// The write lock is free again and nothing was written.
	mustExec(t, nodes[0].DB(), "INSERT INTO t VALUES(2)")
	if got := scanInt(t, linear(t), f.DB(), "SELECT count(*) FROM t"); got != 1 {
		t.Fatalf("got %d", got)
	}
}

func TestAbandonedTxTimesOut(t *testing.T) {
	n := openCluster(t, 1, WithTxTimeout(200*time.Millisecond), WithApplyTimeout(5*time.Second))[0]
	db := n.DB()
	mustExec(t, db, "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	ctx := testCtx(t)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO t VALUES(1)"); err != nil {
		t.Fatal(err)
	}
	// Another writer is blocked only until the transaction times out.
	mustExec(t, db, "INSERT INTO t VALUES(2)")
	if err := tx.Commit(); !errors.Is(err, ErrTxTimeout) {
		t.Fatalf("got %v", err)
	}
	if got := scanInt(t, ctx, db, "SELECT count(*) FROM t"); got != 1 {
		t.Fatalf("got %d", got)
	}
}

func TestReadOnlyTx(t *testing.T) {
	nodes := openCluster(t, 2)
	f := follower(t, nodes)
	mustExec(t, f.DB(), "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	mustExec(t, f.DB(), "INSERT INTO t VALUES(1)")
	ctx := testCtx(t)

	tx, err := f.DB().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := scanInt(t, ctx, tx, "SELECT count(*) FROM t"); got != 1 {
		t.Fatalf("got %d", got)
	}
	// A local read-only transaction does not block writers.
	mustExec(t, f.DB(), "INSERT INTO t VALUES(2)")
	if got := scanInt(t, ctx, tx, "SELECT count(*) FROM t"); got != 1 {
		t.Fatalf("snapshot changed: %d", got)
	}
	var sqlErr *SQLError
	if _, err := tx.ExecContext(ctx, "INSERT INTO t VALUES(3)"); !errors.As(err, &sqlErr) {
		t.Fatalf("got %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// With linearizable consistency the transaction runs on the leader.
	tx, err = f.DB().BeginTx(linear(t), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := scanInt(t, ctx, tx, "SELECT count(*) FROM t"); got != 2 {
		t.Fatalf("got %d", got)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
}

func TestMigrations(t *testing.T) {
	v1 := Migration{Version: 1, Name: "create", SQL: "CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT); CREATE INDEX notes_body ON notes(body)"}
	// Not idempotent on purpose: applying it twice would insert two rows.
	v2 := Migration{Version: 2, Name: "seed", SQL: "INSERT INTO notes(body) VALUES('hello')"}

	first := open(t, testOpts("n0", WithBootstrap(), WithMigrations(v2, v1))...)
	// Several nodes start at once with the same migrations.
	var wg sync.WaitGroup
	nodes := make([]*Node, 3)
	errs := make([]error, 3)
	for i := range nodes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			nodes[i], errs[i] = Open(testOpts(fmt.Sprintf("j%d", i), WithJoin(first.Addr()), WithMigrations(v1, v2))...)
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = nodes[i].Close() })
	}
	if got := scanInt(t, linear(t), nodes[2].DB(), "SELECT count(*) FROM notes"); got != 1 {
		t.Fatalf("seed applied %d times", got)
	}
	if got := scanInt(t, linear(t), first.DB(), "SELECT count(*) FROM "+MigrationsTable); got != 2 {
		t.Fatalf("recorded migrations: %d", got)
	}

	// A newer build adds a migration; older ones are not re-run.
	v3 := Migration{Version: 3, Name: "more", SQL: "INSERT INTO notes(body) VALUES('again')"}
	newer := open(t, testOpts("newer", WithJoin(first.Addr()), WithMigrations(v1, v2, v3))...)
	if got := scanInt(t, linear(t), newer.DB(), "SELECT count(*) FROM notes"); got != 2 {
		t.Fatalf("got %d", got)
	}

	// A broken migration fails Open and leaves no trace.
	bad := Migration{Version: 4, Name: "bad", SQL: "INSERT INTO notes(body) VALUES('partial'); INSERT INTO missing VALUES(1)"}
	if n, err := Open(testOpts("broken", WithJoin(first.Addr()), WithMigrations(v1, v2, v3, bad))...); err == nil {
		_ = n.Close()
		t.Fatal("expected the broken migration to fail")
	}
	if got := scanInt(t, linear(t), first.DB(), "SELECT count(*) FROM notes WHERE body = 'partial'"); got != 0 {
		t.Fatal("failed migration was partially applied")
	}
	if got := scanInt(t, linear(t), first.DB(), "SELECT count(*) FROM "+MigrationsTable); got != 3 {
		t.Fatalf("recorded migrations: %d", got)
	}
}

func TestDynamicMembership(t *testing.T) {
	nodes := openCluster(t, 3)
	db := nodes[0].DB()
	mustExec(t, db, "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	mustExec(t, db, "INSERT INTO t VALUES(1)")
	ctx := testCtx(t)

	// A node joins a running cluster through discovery and has the data.
	joiner := open(t, testOpts("joiner", WithDiscovery(discovery.Static(nodes[1].Addr(), nodes[2].Addr())))...)
	if got := scanInt(t, ctx, joiner.DB(), "SELECT count(*) FROM t"); got != 1 {
		t.Fatalf("joiner sees %d rows", got)
	}
	waitMembers(t, nodes[0], 4)

	// It leaves again.
	if err := joiner.Leave(ctx); err != nil {
		t.Fatal(err)
	}
	waitMembers(t, nodes[0], 3)

	// A node dies without leaving and is evicted by a peer.
	dead := nodes[2]
	if err := dead.Close(); err != nil {
		t.Fatal(err)
	}
	if err := nodes[1].Remove(ctx, dead.ID()); err != nil {
		t.Fatal(err)
	}
	waitMembers(t, nodes[0], 2)
	mustExec(t, nodes[1].DB(), "INSERT INTO t VALUES(2)")
	if got := scanInt(t, linear(t), nodes[0].DB(), "SELECT count(*) FROM t"); got != 2 {
		t.Fatalf("got %d", got)
	}
}

func waitMembers(t testing.TB, n *Node, want int) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if m, err := n.Members(); err == nil && len(m) == want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	m, err := n.Members()
	t.Fatalf("expected %d members, have %+v (%v)", want, m, err)
}

func TestLeaderLossAndRecovery(t *testing.T) {
	nodes := openCluster(t, 3, WithApplyTimeout(15*time.Second))
	mustExec(t, nodes[0].DB(), "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	var leader *Node
	var rest []*Node
	for _, n := range nodes {
		if n.IsLeader() {
			leader = n
		} else {
			rest = append(rest, n)
		}
	}
	if leader == nil {
		t.Fatal("no leader")
	}
	if err := leader.Close(); err != nil {
		t.Fatal(err)
	}
	// Writes resume on their own once a new leader is elected.
	mustExec(t, rest[0].DB(), "INSERT INTO t VALUES(1)")
	mustExec(t, rest[1].DB(), "INSERT INTO t VALUES(2)")
	if got := scanInt(t, linear(t), rest[0].DB(), "SELECT count(*) FROM t"); got != 2 {
		t.Fatalf("got %d", got)
	}
}

func TestNoQuorum(t *testing.T) {
	nodes := openCluster(t, 2, WithApplyTimeout(500*time.Millisecond))
	mustExec(t, nodes[0].DB(), "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	mustExec(t, nodes[1].DB(), "INSERT INTO t VALUES(1)")
	// A local read waits until the follower has applied its own write.
	if got := scanInt(t, testCtx(t), nodes[1].DB(), "SELECT count(*) FROM t"); got != 1 {
		t.Fatalf("got %d", got)
	}
	if err := nodes[0].Close(); err != nil {
		t.Fatal(err)
	}
	survivor := nodes[1]
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if _, addr := survivor.Leader(); addr == "" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, err := survivor.DB().Exec("INSERT INTO t VALUES(2)"); !errors.Is(err, ErrNoLeader) {
		t.Fatalf("got %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := survivor.WaitForLeader(ctx); !errors.Is(err, ErrNoLeader) {
		t.Fatalf("got %v", err)
	}
	// Local reads still work.
	if got := scanInt(t, testCtx(t), survivor.DB(), "SELECT count(*) FROM t"); got != 1 {
		t.Fatalf("got %d", got)
	}
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	return ln.Addr().String()
}

func TestPersistenceAcrossRestart(t *testing.T) {
	dir, addr := t.TempDir(), freePort(t)
	opts := []Option{
		WithNodeID("solo"), WithDataDir(dir), WithBindAddr(addr), WithBootstrap(), WithLogger(quiet),
		WithHeartbeatTimeout(150 * time.Millisecond), WithElectionTimeout(150 * time.Millisecond),
		WithSnapshotInterval(50 * time.Millisecond), WithSnapshotThreshold(5),
		WithMigrations(Migration{Version: 1, Name: "init", SQL: "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"}),
	}
	n := open(t, opts...)
	for i := 0; i < 20; i++ {
		mustExec(t, n.DB(), "INSERT INTO t(v) VALUES(?)", "x")
	}
	time.Sleep(200 * time.Millisecond) // allow a snapshot
	mustExec(t, n.DB(), "INSERT INTO t(v) VALUES('tail')")
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}

	n2 := open(t, opts...)
	// A plain local read: the database was rebuilt before Open returned.
	if got := scanInt(t, testCtx(t), n2.DB(), "SELECT count(*) FROM t"); got != 21 {
		t.Fatalf("after restart: %d rows", got)
	}
	mustExec(t, n2.DB(), "INSERT INTO t(v) VALUES('more')")
}

func TestConcurrentUse(t *testing.T) {
	nodes := openCluster(t, 3)
	mustExec(t, nodes[0].DB(), "CREATE TABLE counter(id INTEGER PRIMARY KEY, n INTEGER NOT NULL)")
	mustExec(t, nodes[0].DB(), "INSERT INTO counter VALUES(1, 0)")
	const workers, rounds = 6, 10
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			db := nodes[w%len(nodes)].DB()
			ctx := testCtx(t)
			for i := 0; i < rounds; i++ {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Error(err)
					return
				}
				var n int
				if err := tx.QueryRowContext(ctx, "SELECT n FROM counter WHERE id = 1").Scan(&n); err != nil {
					t.Error(err)
					return
				}
				if _, err := tx.ExecContext(ctx, "UPDATE counter SET n = ? WHERE id = 1", n+1); err != nil {
					t.Error(err)
					return
				}
				if err := tx.Commit(); err != nil {
					t.Error(err)
					return
				}
				// Interleave plain reads.
				var seen int
				if err := db.QueryRowContext(ctx, "SELECT n FROM counter WHERE id = 1").Scan(&seen); err != nil {
					t.Error(err)
					return
				}
				if seen < n+1 {
					t.Errorf("node read %d after committing %d", seen, n+1)
					return
				}
			}
		}()
	}
	wg.Wait()
	if got := scanInt(t, linear(t), nodes[1].DB(), "SELECT n FROM counter"); got != workers*rounds {
		t.Fatalf("lost updates: %d", got)
	}
}

func BenchmarkExec(b *testing.B) {
	n := openCluster(b, 1)[0]
	db := n.DB()
	mustExec(b, db, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := db.Exec("INSERT INTO t(v) VALUES(?)", "value"); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkLocalQuery(b *testing.B) {
	n := openCluster(b, 1)[0]
	db := n.DB()
	mustExec(b, db, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
	mustExec(b, db, "INSERT INTO t(v) VALUES('value')")
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var v string
		for pb.Next() {
			if err := db.QueryRow("SELECT v FROM t WHERE id = ?", 1).Scan(&v); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkTxCommit(b *testing.B) {
	n := openCluster(b, 1)[0]
	db := n.DB()
	mustExec(b, db, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
	for b.Loop() {
		tx, err := db.Begin()
		if err != nil {
			b.Fatal(err)
		}
		if _, err := tx.Exec("INSERT INTO t(v) VALUES(?)", "value"); err != nil {
			b.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
	}
}

// TestDirectScanMatchesBuffered reads the same rows in the two ways a
// result set reaches the program: directly from the local database, with
// columns stored straight into the destinations, and buffered from the
// leader. Both must produce the same Go values for every destination type.
func TestDirectScanMatchesBuffered(t *testing.T) {
	nodes := openCluster(t, 2)
	f := follower(t, nodes)
	db := f.DB()
	mustExec(t, db, "CREATE TABLE v(id INTEGER PRIMARY KEY, i INTEGER, r REAL, s TEXT, b BLOB, flag BOOLEAN, at DATETIME, n TEXT)")
	at := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	mustExec(t, db, "INSERT INTO v VALUES(1, ?, ?, ?, ?, ?, ?, NULL)", 42, 2.5, "text", []byte{0, 1, 2}, true, at)
	mustExec(t, db, "INSERT INTO v VALUES(2, ?, ?, ?, ?, ?, ?, NULL)", -7, 0.0, "", []byte{}, false, at.Add(time.Hour))

	type row struct {
		ID   int
		I    int64
		I32  int32
		R    float64
		S    string
		B    []byte
		Flag bool
		At   time.Time
		N    sql.NullString
		Any  any
		Str  string // an integer column read as a string
	}
	read := func(ctx context.Context) []row {
		t.Helper()
		rows, err := db.QueryContext(ctx, "SELECT id, i, i, r, s, b, flag, at, n, s, i FROM v ORDER BY id")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rows.Close() }()
		types, err := rows.ColumnTypes()
		if err != nil || types[0].DatabaseTypeName() != "INTEGER" || types[7].DatabaseTypeName() != "DATETIME" {
			t.Fatalf("column types: %v", err)
		}
		var out []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.ID, &r.I, &r.I32, &r.R, &r.S, &r.B, &r.Flag, &r.At, &r.N, &r.Any, &r.Str); err != nil {
				t.Fatal(err)
			}
			out = append(out, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}
	direct := read(testCtx(t))
	buffered := read(linear(t))
	if len(direct) != 2 || !reflect.DeepEqual(direct, buffered) {
		t.Fatalf("direct and buffered reads differ:\n direct   %+v\n buffered %+v", direct, buffered)
	}
	first := direct[0]
	if first.I != 42 || first.I32 != 42 || first.R != 2.5 || first.S != "text" || !bytes.Equal(first.B, []byte{0, 1, 2}) ||
		!first.Flag || !first.At.Equal(at) || first.N.Valid || first.Any != "text" || first.Str != "42" {
		t.Fatalf("unexpected values: %+v", first)
	}
	// A destination the value does not fit is an error in both modes.
	for _, ctx := range []context.Context{testCtx(t), linear(t)} {
		var n int
		if err := db.QueryRowContext(ctx, "SELECT s FROM v WHERE id = 1").Scan(&n); err == nil {
			t.Fatal("scanning text into an int must fail")
		}
	}
}

// fakeRows is a result set without direct column scanning.
type fakeRows struct{ left int }

func (f *fakeRows) Columns() []string   { return []string{"a"} }
func (f *fakeRows) DeclTypes() []string { return []string{""} }
func (f *fakeRows) Close() error        { return nil }
func (f *fakeRows) Next(dest []any) error {
	if f.left == 0 {
		return io.EOF
	}
	f.left--
	dest[0] = int64(f.left)
	return nil
}

func TestRowsTypeSelection(t *testing.T) {
	if _, ok := newRows(&fakeRows{left: 1}).(driver.RowsColumnScanner); ok {
		t.Fatal("a result set without column scanning must not claim it")
	}
	n := openCluster(t, 1)[0]
	mustExec(t, n.DB(), "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	mustExec(t, n.DB(), "INSERT INTO t VALUES(5), (6)")
	local, err := n.c.Query(testCtx(t), command.Statement{SQL: "SELECT id FROM t ORDER BY id"}, cluster.ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	r := newRows(local)
	defer func() { _ = r.Close() }()
	if _, ok := r.(driver.RowsColumnScanner); !ok {
		t.Fatal("a local read should scan columns directly")
	}
	// Next still works for callers that use the driver interface directly.
	dest := make([]driver.Value, 1)
	if err := r.Next(dest); err != nil || dest[0].(int64) != 5 {
		t.Fatalf("got %v, %v", dest, err)
	}
	if err := r.Next(dest); err != nil || dest[0].(int64) != 6 {
		t.Fatalf("got %v, %v", dest, err)
	}
	if err := r.Next(dest); err != io.EOF {
		t.Fatalf("got %v", err)
	}
}

// TestNodesStayIdenticalUnderConflicts writes through every node at once
// with statements that fail in all the ways the store treats specially
// when it applies several log entries in one database transaction: plain
// constraint failures, failures inside multi statement transactions, and
// statements that roll back the whole transaction. How entries are grouped
// differs between nodes, the resulting data must not.
func TestNodesStayIdenticalUnderConflicts(t *testing.T) {
	nodes := openCluster(t, 3)
	db := nodes[0].DB()
	mustExec(t, db, "CREATE TABLE p(id INTEGER PRIMARY KEY, v TEXT UNIQUE)")
	mustExec(t, db, "CREATE TABLE c(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id), n INTEGER CHECK(n >= 0))")
	mustExec(t, db, "CREATE TABLE log(id INTEGER PRIMARY KEY AUTOINCREMENT, msg TEXT)")
	mustExec(t, db, "CREATE TRIGGER c_boom AFTER INSERT ON c WHEN new.n = 99 BEGIN SELECT RAISE(ROLLBACK, 'boom'); END")
	mustExec(t, db, "CREATE TRIGGER c_log AFTER INSERT ON c BEGIN INSERT INTO log(msg) VALUES('c ' || new.id); END")

	ctx := testCtx(t)
	const workers, rounds = 24, 60
	var wg sync.WaitGroup
	var ok, failed atomic.Int64
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(w), 3))
			db := nodes[w%len(nodes)].DB()
			count := func(err error) {
				if err != nil {
					failed.Add(1)
				} else {
					ok.Add(1)
				}
			}
			for range rounds {
				key, id := fmt.Sprintf("k%d", r.IntN(40)), r.IntN(40)+1
				var err error
				switch r.IntN(8) {
				case 0, 1:
					_, err = db.ExecContext(ctx, "INSERT INTO p(v) VALUES(?)", key)
				case 2:
					_, err = db.ExecContext(ctx, "INSERT OR ROLLBACK INTO p(v) VALUES(?)", key)
				case 3:
					_, err = db.ExecContext(ctx, "INSERT INTO c(pid, n) VALUES(?, ?)", id, r.IntN(5)-1)
				case 4:
					_, err = db.ExecContext(ctx, "INSERT INTO c(pid, n) VALUES(?, 99)", id)
				case 5:
					_, err = db.ExecContext(ctx, "UPDATE p SET v = ? WHERE id = ?", key, id)
				case 6:
					_, err = db.ExecContext(ctx, "DELETE FROM p WHERE id = ?", id)
				default:
					var tx *sql.Tx
					if tx, err = db.BeginTx(ctx, nil); err != nil {
						break
					}
					if _, err = tx.ExecContext(ctx, "INSERT INTO p(v) VALUES(?)", key); err == nil {
						_, err = tx.ExecContext(ctx, "INSERT INTO c(pid, n) VALUES(?, 1)", id)
					}
					if err != nil {
						_ = tx.Rollback()
						break
					}
					err = tx.Commit()
				}
				count(err)
			}
		}()
	}
	wg.Wait()
	if ok.Load() < 100 || failed.Load() < 100 {
		t.Fatalf("%d statements succeeded and %d failed; the test needs plenty of both", ok.Load(), failed.Load())
	}

	dump := func(n *Node) string {
		var sb strings.Builder
		for _, q := range []string{
			"SELECT id, v FROM p ORDER BY id", "SELECT id, pid, n FROM c ORDER BY id",
			"SELECT id, msg FROM log ORDER BY id", "SELECT name, seq FROM sqlite_sequence ORDER BY name",
		} {
			rows, err := n.DB().QueryContext(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			for rows.Next() {
				var a, b, c sql.NullString
				dest := []any{&a, &b, &c}
				cols, _ := rows.Columns()
				if err := rows.Scan(dest[:len(cols)]...); err != nil {
					t.Fatal(err)
				}
				fmt.Fprintf(&sb, "%s|%s|%s\n", a.String, b.String, c.String)
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			_ = rows.Close()
			sb.WriteString("--\n")
		}
		return sb.String()
	}
	// A marker written last tells when a node has applied everything.
	mustExec(t, db, "INSERT INTO log(msg) VALUES('end')")
	want := dump(nodes[0])
	if !strings.Contains(want, "|end|") {
		t.Fatal("the leader's copy lacks the final write")
	}
	for _, n := range nodes[1:] {
		deadline := time.Now().Add(10 * time.Second)
		var got string
		for got = dump(n); got != want && time.Now().Before(deadline); got = dump(n) {
			time.Sleep(20 * time.Millisecond)
		}
		if got != want {
			t.Fatalf("node %s differs from node %s:\n%s\nversus\n%s", n.ID(), nodes[0].ID(), got, want)
		}
	}
}
