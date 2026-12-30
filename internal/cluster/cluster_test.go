package cluster

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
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

func testConfig(id string) Config {
	return Config{
		NodeID:           id,
		InMemory:         true,
		BindAddr:         "127.0.0.1:0",
		Secret:           []byte("test-secret"),
		HeartbeatTimeout: 150 * time.Millisecond,
		ElectionTimeout:  150 * time.Millisecond,
		ApplyTimeout:     10 * time.Second,
		JoinTimeout:      20 * time.Second,
	}
}

func start(t testing.TB, cfg Config) *Cluster {
	t.Helper()
	c, err := New(cfg)
	if err != nil {
		t.Fatalf("start %s: %v", cfg.NodeID, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func ctxT(t testing.TB) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// startCluster boots n in-memory nodes; the first one bootstraps.
func startCluster(t testing.TB, n int, mutate ...func(*Config)) []*Cluster {
	t.Helper()
	var nodes []*Cluster
	for i := 0; i < n; i++ {
		cfg := testConfig(fmt.Sprintf("n%d", i))
		if i == 0 {
			cfg.Bootstrap = true
		} else {
			cfg.Join = []string{nodes[0].Addr()}
		}
		for _, m := range mutate {
			m(&cfg)
		}
		c := start(t, cfg)
		if i == 0 {
			if err := c.WaitForLeader(ctxT(t)); err != nil {
				t.Fatal(err)
			}
		}
		nodes = append(nodes, c)
	}
	return nodes
}

func exec(t testing.TB, c *Cluster, sql string, args ...any) *command.Response {
	t.Helper()
	resp, err := c.Execute(ctxT(t), &command.Batch{Statements: []command.Statement{stmt(sql, args...)}})
	if err != nil {
		t.Fatalf("exec %q on %s: %v", sql, c.ID(), err)
	}
	return resp
}

func drain(t testing.TB, rows Rows) [][]any {
	t.Helper()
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

func query(t testing.TB, c *Cluster, linearizable bool, sql string, args ...any) [][]any {
	t.Helper()
	rows, err := c.Query(ctxT(t), stmt(sql, args...), ReadOptions{Linearizable: linearizable})
	if err != nil {
		t.Fatalf("query %q on %s: %v", sql, c.ID(), err)
	}
	return drain(t, rows)
}

func count(t testing.TB, c *Cluster, table string) int64 {
	t.Helper()
	return query(t, c, false, "SELECT count(*) FROM "+table)[0][0].(int64)
}

// eventually retries check until it passes or the deadline expires.
func eventually(t testing.TB, what string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func leaderOf(t testing.TB, nodes []*Cluster) *Cluster {
	t.Helper()
	var leader *Cluster
	eventually(t, "a leader", func() bool {
		for _, n := range nodes {
			if n.IsLeader() {
				leader = n
				return true
			}
		}
		return false
	})
	return leader
}

func followerOf(t testing.TB, nodes []*Cluster) *Cluster {
	t.Helper()
	leader := leaderOf(t, nodes)
	for _, n := range nodes {
		if n != leader {
			return n
		}
	}
	t.Fatal("no follower")
	return nil
}

func TestConfigValidation(t *testing.T) {
	for name, cfg := range map[string]Config{
		"no id":       {InMemory: true, BindAddr: "127.0.0.1:0"},
		"no data dir": {NodeID: "a", BindAddr: "127.0.0.1:0"},
		"no bind":     {NodeID: "a", InMemory: true},
		"bad raft":    {NodeID: "a", InMemory: true, BindAddr: "127.0.0.1:0", Bootstrap: true, HeartbeatTimeout: time.Nanosecond},
		"bad bind":    {NodeID: "a", InMemory: true, BindAddr: "nope", Bootstrap: true},
		"no role":     {NodeID: "a", InMemory: true, BindAddr: "127.0.0.1:0"},
	} {
		if c, err := New(cfg); err == nil {
			_ = c.Close()
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestSingleNode(t *testing.T) {
	c := startCluster(t, 1)[0]
	exec(t, c, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
	resp := exec(t, c, "INSERT INTO t(v) VALUES(?)", "a")
	if r := resp.Results[0].Result; r.LastInsertID != 1 || r.RowsAffected != 1 {
		t.Fatalf("result: %+v", r)
	}
	if got := query(t, c, false, "SELECT v FROM t"); len(got) != 1 || got[0][0] != "a" {
		t.Fatalf("local read: %v", got)
	}
	if got := query(t, c, true, "SELECT v FROM t"); len(got) != 1 || got[0][0] != "a" {
		t.Fatalf("linearizable read: %v", got)
	}
	// Writes disguised as queries are replicated.
	for _, lin := range []bool{false, true} {
		got := query(t, c, lin, "INSERT INTO t(v) VALUES('b') RETURNING id")
		if len(got) != 1 {
			t.Fatalf("returning: %v", got)
		}
	}
	if n := count(t, c, "t"); n != 3 {
		t.Fatalf("count: %d", n)
	}

	ctx := ctxT(t)
	_, err := c.Execute(ctx, &command.Batch{Statements: []command.Statement{stmt("INSERT INTO t(id) VALUES(1)")}})
	if !command.IsKind(err, command.ErrSQL) || command.AsError(err).Code == 0 {
		t.Fatalf("expected SQL error with code, got %v", err)
	}
	_, err = c.Execute(ctx, &command.Batch{Statements: []command.Statement{stmt("INSERT INTO t(v) VALUES(random())")}})
	if !command.IsKind(err, command.ErrNondeterministic) {
		t.Fatalf("got %v", err)
	}
	_, err = c.Execute(ctx, &command.Batch{Statements: []command.Statement{stmt("BEGIN")}})
	if !command.IsKind(err, command.ErrUnsupported) {
		t.Fatalf("got %v", err)
	}
	if _, err := c.Query(ctx, stmt("SELECT nope"), ReadOptions{}); !command.IsKind(err, command.ErrSQL) {
		t.Fatalf("got %v", err)
	}
	if _, err := c.Query(ctx, stmt("SELECT nope"), ReadOptions{Linearizable: true}); !command.IsKind(err, command.ErrSQL) {
		t.Fatalf("got %v", err)
	}
	// Reads may use non-deterministic functions.
	if got := query(t, c, false, "SELECT datetime('now')"); len(got) != 1 {
		t.Fatalf("got %v", got)
	}

	members, err := c.Members()
	if err != nil || len(members) != 1 || !members[0].Leader || !members[0].Current || !members[0].Voter {
		t.Fatalf("members: %+v %v", members, err)
	}
	if id, addr := c.Leader(); id != c.ID() || addr != c.Addr() {
		t.Fatalf("leader: %s %s", id, addr)
	}
	// Leaving as the only member just shuts down.
	if err := c.Leave(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Leave(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Execute(ctx, &command.Batch{}); !command.IsKind(err, command.ErrClosed) {
		t.Fatalf("got %v", err)
	}
	if _, err := c.Query(ctx, stmt("SELECT 1"), ReadOptions{}); !command.IsKind(err, command.ErrClosed) {
		t.Fatalf("got %v", err)
	}
	if _, err := c.Begin(ctx, false); !command.IsKind(err, command.ErrClosed) {
		t.Fatalf("got %v", err)
	}
	if err := c.WaitForLeader(ctx); err == nil {
		t.Fatal("expected error")
	}
}

func TestReplicationAndForwarding(t *testing.T) {
	nodes := startCluster(t, 3)
	f := followerOf(t, nodes)
	exec(t, f, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
	for i := 0; i < 20; i++ {
		// Alternate the node used for writing.
		n := nodes[i%len(nodes)]
		exec(t, n, "INSERT INTO t(v) VALUES(?)", fmt.Sprintf("v%d", i))
		// A node must observe its own write immediately.
		if got := count(t, n, "t"); got != int64(i+1) {
			t.Fatalf("node %s does not see its own write: %d want %d", n.ID(), got, i+1)
		}
	}
	for _, n := range nodes {
		eventually(t, "replication to "+n.ID(), func() bool { return count(t, n, "t") == 20 })
	}
	// Linearizable reads from a follower see everything at once.
	exec(t, leaderOf(t, nodes), "INSERT INTO t(v) VALUES('last')")
	for _, n := range nodes {
		if got := query(t, n, true, "SELECT count(*) FROM t")[0][0]; got != int64(21) {
			t.Fatalf("linearizable read on %s: %v", n.ID(), got)
		}
	}
	// A write through Query on a follower.
	got := query(t, f, false, "INSERT INTO t(v) VALUES('ret') RETURNING v")
	if len(got) != 1 || got[0][0] != "ret" {
		t.Fatalf("returning: %v", got)
	}
	got = query(t, f, true, "UPDATE t SET v = 'x' WHERE v = 'ret' RETURNING v")
	if len(got) != 1 || got[0][0] != "x" {
		t.Fatalf("returning: %v", got)
	}
	if _, err := f.Query(ctxT(t), stmt("SELECT nope"), ReadOptions{Linearizable: true}); !command.IsKind(err, command.ErrSQL) {
		t.Fatalf("got %v", err)
	}

	members, err := f.Members()
	if err != nil || len(members) != 3 {
		t.Fatalf("members: %+v %v", members, err)
	}
	leaders := 0
	for _, m := range members {
		if m.Leader {
			leaders++
		}
	}
	if leaders != 1 {
		t.Fatalf("expected one leader in %+v", members)
	}
}

func TestTransactions(t *testing.T) {
	nodes := startCluster(t, 3)
	leader, follower := leaderOf(t, nodes), followerOf(t, nodes)
	exec(t, leader, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")

	for _, n := range []*Cluster{leader, follower} {
		t.Run(n.ID(), func(t *testing.T) {
			ctx := ctxT(t)
			before := query(t, n, true, "SELECT count(*) FROM t")[0][0].(int64)

			tx, err := n.Begin(ctx, false)
			if err != nil {
				t.Fatal(err)
			}
			res, err := tx.Exec(ctx, stmt("INSERT INTO t(v) VALUES('a')"))
			if err != nil || res.RowsAffected != 1 || res.LastInsertID == 0 {
				t.Fatalf("exec: %+v %v", res, err)
			}
			rows, err := tx.Query(ctx, stmt("INSERT INTO t(v) VALUES('b') RETURNING id"))
			if err != nil {
				t.Fatal(err)
			}
			if got := drain(t, rows); len(got) != 1 {
				t.Fatalf("returning: %v", got)
			}
			// The transaction sees its own writes; nobody else does.
			rows, err = tx.Query(ctx, stmt("SELECT count(*) FROM t"))
			if err != nil {
				t.Fatal(err)
			}
			if got := drain(t, rows)[0][0]; got != before+2 {
				t.Fatalf("read-your-writes: %v", got)
			}
			if got := count(t, leader, "t"); got != before {
				t.Fatalf("dirty read on leader: %d", got)
			}
			// Statement errors do not end the transaction.
			if _, err := tx.Exec(ctx, stmt("INSERT INTO nope VALUES(1)")); !command.IsKind(err, command.ErrSQL) {
				t.Fatalf("got %v", err)
			}
			if _, err := tx.Query(ctx, stmt("SELECT nope")); !command.IsKind(err, command.ErrSQL) {
				t.Fatalf("got %v", err)
			}
			if _, err := tx.Exec(ctx, stmt("INSERT INTO t(v) VALUES(random())")); !command.IsKind(err, command.ErrNondeterministic) {
				t.Fatalf("got %v", err)
			}
			if _, err := tx.Query(ctx, stmt("INSERT INTO t(v) VALUES(random()) RETURNING id")); !command.IsKind(err, command.ErrNondeterministic) {
				t.Fatalf("got %v", err)
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if got := count(t, n, "t"); got != before+2 {
				t.Fatalf("after commit on %s: %d", n.ID(), got)
			}
			if _, err := tx.Exec(ctx, stmt("SELECT 1")); !command.IsKind(err, command.ErrTxDone) {
				t.Fatalf("got %v", err)
			}
			if err := tx.Commit(ctx); !command.IsKind(err, command.ErrTxDone) {
				t.Fatalf("got %v", err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}

			// Rollback discards everything.
			tx, err = n.Begin(ctx, false)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, stmt("DELETE FROM t")); err != nil {
				t.Fatal(err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			if got := query(t, n, true, "SELECT count(*) FROM t")[0][0]; got != before+2 {
				t.Fatalf("after rollback: %v", got)
			}

			// A transaction without writes commits trivially.
			tx, err = n.Begin(ctx, false)
			if err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}

			// A statement that makes the database abandon the transaction
			// ends it and frees the cluster for other writes.
			tx, err = n.Begin(ctx, false)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, stmt("INSERT INTO t(v) VALUES('lost')")); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, stmt("INSERT OR ROLLBACK INTO t(id) VALUES(1)")); !command.IsKind(err, command.ErrSQL) {
				t.Fatalf("got %v", err)
			}
			if err := tx.Commit(ctx); err == nil {
				t.Fatal("commit must fail after an automatic rollback")
			}
			_ = tx.Rollback()
			exec(t, n, "INSERT INTO t(v) VALUES('after')")
			if got := query(t, n, true, "SELECT count(*) FROM t WHERE v = 'lost'")[0][0]; got != int64(0) {
				t.Fatal("abandoned transaction leaked a write")
			}
		})
	}
	for _, n := range nodes {
		eventually(t, "convergence on "+n.ID(), func() bool { return count(t, n, "t") == 6 })
	}
}

func TestDeferredConstraintFailsAtCommit(t *testing.T) {
	c := startCluster(t, 1)[0]
	ctx := ctxT(t)
	exec(t, c, "CREATE TABLE p(id INTEGER PRIMARY KEY)")
	exec(t, c, "CREATE TABLE c(p INTEGER REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED)")
	tx, err := c.Begin(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, stmt("INSERT INTO c VALUES(5)")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); !command.IsKind(err, command.ErrSQL) {
		t.Fatalf("expected constraint failure at commit, got %v", err)
	}
	if n := count(t, c, "c"); n != 0 {
		t.Fatalf("count: %d", n)
	}
}

func TestReadOnlyLocalTx(t *testing.T) {
	c := startCluster(t, 1)[0]
	ctx := ctxT(t)
	exec(t, c, "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	tx, err := c.Begin(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	exec(t, c, "INSERT INTO t VALUES(1)")
	rows, err := tx.Query(ctx, stmt("SELECT count(*) FROM t"))
	if err != nil {
		t.Fatal(err)
	}
	// The snapshot is taken at the first read, which follows the insert.
	if got := drain(t, rows)[0][0]; got != int64(1) {
		t.Fatalf("got %v", got)
	}
	exec(t, c, "INSERT INTO t VALUES(2)")
	rows, _ = tx.Query(ctx, stmt("SELECT count(*) FROM t"))
	if got := drain(t, rows)[0][0]; got != int64(1) {
		t.Fatalf("snapshot not stable: %v", got)
	}
	if _, err := tx.Exec(ctx, stmt("INSERT INTO t VALUES(3)")); !command.IsKind(err, command.ErrSQL) {
		t.Fatalf("got %v", err)
	}
	if _, err := tx.Query(ctx, stmt("INSERT INTO t VALUES(3) RETURNING id")); !command.IsKind(err, command.ErrSQL) {
		t.Fatalf("got %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
}

func TestTxExcludesOtherWrites(t *testing.T) {
	nodes := startCluster(t, 2)
	leader, follower := leaderOf(t, nodes), followerOf(t, nodes)
	exec(t, leader, "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	ctx := ctxT(t)
	tx, err := follower.Begin(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, stmt("INSERT INTO t VALUES(1)")); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := leader.Execute(ctx, &command.Batch{Statements: []command.Statement{stmt("INSERT INTO t VALUES(2)")}})
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("write must wait for the open transaction, got %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	// A second transaction cannot start either.
	short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	if _, err := leader.Begin(short, false); err == nil {
		t.Fatal("expected the second transaction to time out")
	}
	cancel()
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := query(t, follower, true, "SELECT count(*) FROM t")[0][0]; got != int64(2) {
		t.Fatalf("got %v", got)
	}
}

func TestTxTimeout(t *testing.T) {
	nodes := startCluster(t, 2, func(c *Config) { c.TxTimeout = 300 * time.Millisecond })
	leader, follower := leaderOf(t, nodes), followerOf(t, nodes)
	exec(t, leader, "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	for _, n := range []*Cluster{leader, follower} {
		ctx := ctxT(t)
		tx, err := n.Begin(ctx, false)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, stmt("INSERT INTO t VALUES(1)")); err != nil {
			t.Fatal(err)
		}
		time.Sleep(500 * time.Millisecond)
		if _, err := tx.Exec(ctx, stmt("INSERT INTO t VALUES(2)")); !command.IsKind(err, command.ErrTxTimeout) {
			t.Fatalf("%s: got %v", n.ID(), err)
		}
		if err := tx.Commit(ctx); !command.IsKind(err, command.ErrTxTimeout) {
			t.Fatalf("%s: got %v", n.ID(), err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		// The cluster accepts writes again.
		exec(t, n, "INSERT INTO t VALUES(?)", int64(100+len(n.Addr()))+query(t, n, true, "SELECT count(*) FROM t")[0][0].(int64))
	}
	if got := query(t, leader, true, "SELECT count(*) FROM t")[0][0]; got != int64(2) {
		t.Fatalf("got %v", got)
	}
}

func TestRemoteTxDropRollsBack(t *testing.T) {
	nodes := startCluster(t, 2)
	leader, follower := leaderOf(t, nodes), followerOf(t, nodes)
	exec(t, leader, "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	ctx := ctxT(t)
	tx, err := follower.Begin(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, stmt("INSERT INTO t VALUES(1)")); err != nil {
		t.Fatal(err)
	}
	// Sever the connection carrying the transaction.
	tx.(*remoteTx).pc.close()
	if _, err := tx.Exec(ctx, stmt("INSERT INTO t VALUES(2)")); !command.IsKind(err, command.ErrLeadershipLost) {
		t.Fatalf("got %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	// The leader released the write lock and kept nothing.
	exec(t, leader, "INSERT INTO t VALUES(3)")
	if got := query(t, leader, true, "SELECT count(*) FROM t")[0][0]; got != int64(1) {
		t.Fatalf("got %v", got)
	}
}

func TestLeaderFailover(t *testing.T) {
	nodes := startCluster(t, 3)
	leader := leaderOf(t, nodes)
	exec(t, leader, "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	exec(t, leader, "INSERT INTO t VALUES(1)")

	// A transaction open on the leader is lost with it.
	var rest []*Cluster
	for _, n := range nodes {
		if n != leader {
			rest = append(rest, n)
		}
	}
	ctx := ctxT(t)
	tx, err := rest[0].Begin(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, stmt("INSERT INTO t VALUES(50)")); err != nil {
		t.Fatal(err)
	}
	if err := leader.Close(); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err == nil {
		t.Fatal("commit must fail after the leader died")
	}
	_ = tx.Rollback()

	newLeader := leaderOf(t, rest)
	if newLeader == leader {
		t.Fatal("old leader still leading")
	}
	for i, n := range rest {
		exec(t, n, "INSERT INTO t VALUES(?)", int64(10+i))
	}
	for _, n := range rest {
		if got := query(t, n, true, "SELECT count(*) FROM t")[0][0]; got != int64(3) {
			t.Fatalf("%s: got %v", n.ID(), got)
		}
	}
	// Evict the dead node from a follower.
	follower := followerOf(t, rest)
	if err := follower.Remove(ctx, leader.ID()); err != nil {
		t.Fatal(err)
	}
	if err := follower.Remove(ctx, "unknown"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "member list to shrink", func() bool {
		m, err := follower.Members()
		return err == nil && len(m) == 2
	})
}

func TestNoLeader(t *testing.T) {
	nodes := startCluster(t, 3, func(c *Config) { c.ApplyTimeout = 500 * time.Millisecond })
	exec(t, nodes[0], "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	survivor := followerOf(t, nodes)
	eventually(t, "replication to the survivor", func() bool { return survivor.AppliedIndex() >= nodes[0].AppliedIndex() })
	for _, n := range nodes {
		if n != survivor {
			_ = n.Close()
		}
	}
	eventually(t, "leader to disappear", func() bool { _, addr := survivor.Leader(); return addr == "" })
	_, err := survivor.Execute(context.Background(), &command.Batch{Statements: []command.Statement{stmt("INSERT INTO t VALUES(1)")}})
	if !command.IsKind(err, command.ErrNoLeader) {
		t.Fatalf("got %v", err)
	}
	if _, err := survivor.Query(context.Background(), stmt("SELECT 1"), ReadOptions{Linearizable: true}); !command.IsKind(err, command.ErrNoLeader) {
		t.Fatalf("got %v", err)
	}
	if _, err := survivor.Begin(context.Background(), false); !command.IsKind(err, command.ErrNoLeader) {
		t.Fatalf("got %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := survivor.WaitForLeader(ctx); !command.IsKind(err, command.ErrNoLeader) {
		t.Fatalf("got %v", err)
	}
	// Local reads keep working without a leader.
	if got := count(t, survivor, "t"); got != 0 {
		t.Fatalf("got %d", got)
	}
}

func TestLeave(t *testing.T) {
	nodes := startCluster(t, 3)
	exec(t, nodes[0], "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	ctx := ctxT(t)

	follower := followerOf(t, nodes)
	if err := follower.Leave(ctx); err != nil {
		t.Fatalf("follower leave: %v", err)
	}
	var rest []*Cluster
	for _, n := range nodes {
		if n != follower {
			rest = append(rest, n)
		}
	}
	eventually(t, "two members", func() bool {
		m, err := rest[0].Members()
		return err == nil && len(m) == 2
	})

	leader := leaderOf(t, rest)
	if err := leader.Leave(ctx); err != nil {
		t.Fatalf("leader leave: %v", err)
	}
	var last *Cluster
	for _, n := range rest {
		if n != leader {
			last = n
		}
	}
	eventually(t, "the last node to lead alone", func() bool {
		m, err := last.Members()
		return err == nil && len(m) == 1 && last.IsLeader()
	})
	exec(t, last, "INSERT INTO t VALUES(1)")
}

func TestNonVoter(t *testing.T) {
	nodes := startCluster(t, 1)
	cfg := testConfig("replica")
	cfg.Join = []string{nodes[0].Addr()}
	cfg.NonVoter = true
	replica := start(t, cfg)
	exec(t, replica, "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	exec(t, replica, "INSERT INTO t VALUES(1)")
	if got := count(t, replica, "t"); got != 1 {
		t.Fatalf("got %d", got)
	}
	members, err := nodes[0].Members()
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range members {
		if m.ID == "replica" && m.Voter {
			t.Fatal("replica must not vote")
		}
	}
}

func TestJoinThroughFollowerAndDiscovery(t *testing.T) {
	nodes := startCluster(t, 2)
	follower := followerOf(t, nodes)
	exec(t, nodes[0], "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	exec(t, nodes[0], "INSERT INTO t VALUES(1)")

	calls := 0
	cfg := testConfig("late")
	cfg.Discover = func(context.Context) ([]string, error) {
		calls++
		if calls == 1 {
			return nil, errors.New("dns not ready")
		}
		return []string{follower.Addr(), ""}, nil
	}
	late := start(t, cfg)
	// The joiner has caught up by the time New returns.
	if got := count(t, late, "t"); got != 1 {
		t.Fatalf("got %d", got)
	}
	if calls < 2 {
		t.Fatalf("discovery calls: %d", calls)
	}
}

func TestJoinFailures(t *testing.T) {
	nodes := startCluster(t, 1)
	cfg := testConfig("intruder")
	cfg.Secret = []byte("wrong")
	cfg.Join = []string{nodes[0].Addr()}
	cfg.JoinTimeout = 500 * time.Millisecond
	if c, err := New(cfg); err == nil {
		_ = c.Close()
		t.Fatal("expected join to fail with the wrong secret")
	}
	if rep := nodes[0].leaderJoin("", "", true); rep.Err == nil {
		t.Fatal("expected error")
	}
}

func TestRejoinReplacesStaleMember(t *testing.T) {
	nodes := startCluster(t, 3)
	exec(t, nodes[0], "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	victim := followerOf(t, nodes)
	id := victim.ID()
	_ = victim.Close()

	// The same ID comes back on a new address with empty state.
	cfg := testConfig(id)
	var alive *Cluster
	for _, n := range nodes {
		if n != victim {
			alive = n
			cfg.Join = append(cfg.Join, n.Addr())
		}
	}
	fresh := start(t, cfg)
	exec(t, fresh, "INSERT INTO t VALUES(1)")
	eventually(t, "three members with the new address", func() bool {
		m, err := alive.Members()
		if err != nil || len(m) != 3 {
			return false
		}
		for _, x := range m {
			if x.ID == id {
				return x.Addr == fresh.Addr()
			}
		}
		return false
	})
}

func TestSnapshotAndLateJoiner(t *testing.T) {
	nodes := startCluster(t, 1, func(c *Config) { c.TrailingLogs = 1 })
	leader := nodes[0]
	exec(t, leader, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
	for i := 0; i < 50; i++ {
		exec(t, leader, "INSERT INTO t(v) VALUES(?)", "x")
	}
	if err := leader.Snapshot(); err != nil {
		t.Fatal(err)
	}
	exec(t, leader, "INSERT INTO t(v) VALUES('after snapshot')")

	cfg := testConfig("late")
	cfg.Join = []string{leader.Addr()}
	late := start(t, cfg)
	if got := count(t, late, "t"); got != 51 {
		t.Fatalf("late joiner has %d rows", got)
	}
	exec(t, late, "INSERT INTO t(v) VALUES('from late')")
	if got := query(t, leader, true, "SELECT count(*) FROM t")[0][0]; got != int64(52) {
		t.Fatalf("got %v", got)
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	return ln.Addr().String()
}

func TestRestartFromDisk(t *testing.T) {
	dirs := []string{t.TempDir(), t.TempDir()}
	addrs := []string{freeAddr(t), freeAddr(t)}
	cfg := func(i int) Config {
		c := testConfig(fmt.Sprintf("d%d", i))
		c.InMemory = false
		c.DataDir = dirs[i]
		c.BindAddr = addrs[i]
		c.SnapshotThreshold = 8
		c.SnapshotInterval = 50 * time.Millisecond
		c.TrailingLogs = 2
		if i == 0 {
			c.Bootstrap = true
		} else {
			c.Join = []string{addrs[0]}
		}
		return c
	}
	a := start(t, cfg(0))
	if err := a.WaitForLeader(ctxT(t)); err != nil {
		t.Fatal(err)
	}
	b := start(t, cfg(1))
	exec(t, a, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
	for i := 0; i < 30; i++ {
		exec(t, b, "INSERT INTO t(v) VALUES(?)", "x")
	}
	// Give the automatic snapshot a moment so the restart exercises both
	// snapshot restore and log replay.
	time.Sleep(300 * time.Millisecond)
	exec(t, a, "INSERT INTO t(v) VALUES('tail')")

	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	// Both come back with the bootstrap and join options still set. They
	// start concurrently because neither can catch up without the other.
	both := make([]*Cluster, 2)
	var wg sync.WaitGroup
	for i := range both {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := New(cfg(i))
			if err != nil {
				t.Error(err)
				return
			}
			both[i] = c
		}()
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	a2, b2 := both[0], both[1]
	t.Cleanup(func() { _ = a2.Close(); _ = b2.Close() })
	// The database was rebuilt before New returned.
	for _, n := range both {
		if got := count(t, n, "t"); got != 31 {
			t.Fatalf("%s has %d rows after restart", n.ID(), got)
		}
	}
	exec(t, b2, "INSERT INTO t(v) VALUES('post restart')")
	if got := query(t, a2, true, "SELECT count(*) FROM t")[0][0]; got != int64(32) {
		t.Fatalf("got %v", got)
	}
	m, err := a2.Members()
	if err != nil || len(m) != 2 {
		t.Fatalf("members: %+v %v", m, err)
	}
}

func TestRestartWithNewAddress(t *testing.T) {
	nodes := startCluster(t, 2)
	exec(t, nodes[0], "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	dir := t.TempDir()
	cfg := func() Config {
		c := testConfig("disk")
		c.InMemory = false
		c.DataDir = dir
		c.Join = []string{nodes[0].Addr(), nodes[1].Addr()}
		return c
	}
	first := start(t, cfg())
	exec(t, first, "INSERT INTO t VALUES(1)")
	oldAddr := first.Addr()
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	// Port 0 gives the restarted node a different address.
	second := start(t, cfg())
	if second.Addr() == oldAddr {
		t.Skip("the operating system handed out the same port again")
	}
	eventually(t, "the new address to be known", func() bool {
		m, err := nodes[0].Members()
		if err != nil || len(m) != 3 {
			return false
		}
		for _, x := range m {
			if x.ID == "disk" {
				return x.Addr == second.Addr()
			}
		}
		return false
	})
	// The restarted node rebuilt its database before New returned.
	if got := count(t, second, "t"); got != 1 {
		t.Fatalf("restarted node has %d rows", got)
	}
	exec(t, second, "INSERT INTO t VALUES(2)")
	if got := query(t, nodes[0], true, "SELECT count(*) FROM t")[0][0]; got != int64(2) {
		t.Fatalf("got %v", got)
	}
}

// TestReturnAfterLeave covers a node that left the cluster and later comes
// back with the data directory it had when it left, as happens when a
// deployment is scaled down and up again while keeping its volumes.
func TestReturnAfterLeave(t *testing.T) {
	nodes := startCluster(t, 3)
	exec(t, nodes[0], "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	dir, addr := t.TempDir(), freeAddr(t)
	cfg := func() Config {
		c := testConfig("returning")
		c.InMemory = false
		c.DataDir = dir
		c.BindAddr = addr
		for _, n := range nodes {
			c.Join = append(c.Join, n.Addr())
		}
		return c
	}
	first := start(t, cfg())
	exec(t, first, "INSERT INTO t VALUES(1)")
	if err := first.Leave(ctxT(t)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "three members after the leave", func() bool {
		m, err := nodes[0].Members()
		return err == nil && len(m) == 3
	})
	// The cluster moves on while the node is away.
	exec(t, nodes[1], "INSERT INTO t VALUES(2)")

	back := start(t, cfg())
	eventually(t, "the node to be a member again", func() bool {
		m, err := nodes[0].Members()
		return err == nil && len(m) == 4
	})
	eventually(t, "the node to catch up", func() bool { return back.AppliedIndex() >= nodes[0].AppliedIndex() })
	if got := count(t, back, "t"); got != 2 {
		t.Fatalf("returning node has %d rows", got)
	}
	exec(t, back, "INSERT INTO t VALUES(3)")
	if got := query(t, nodes[2], true, "SELECT count(*) FROM t")[0][0]; got != int64(3) {
		t.Fatalf("got %v", got)
	}
	// It did not disturb the existing leader's cluster on the way in.
	if m, err := back.Members(); err != nil || len(m) != 4 {
		t.Fatalf("members seen by the returning node: %+v %v", m, err)
	}
}

// TestSameAddressDifferentID covers a replacement instance that reuses the
// address of a member that is gone.
func TestSameAddressDifferentID(t *testing.T) {
	nodes := startCluster(t, 3)
	exec(t, nodes[0], "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	victim := followerOf(t, nodes)
	addr := victim.Addr()
	_ = victim.Close()
	cfg := testConfig("replacement")
	cfg.BindAddr = addr
	for _, n := range nodes {
		if n != victim {
			cfg.Join = append(cfg.Join, n.Addr())
		}
	}
	repl := start(t, cfg)
	exec(t, repl, "INSERT INTO t VALUES(1)")
	m, err := repl.Members()
	if err != nil || len(m) != 3 {
		t.Fatalf("members: %+v %v", m, err)
	}
	for _, x := range m {
		if x.ID == victim.ID() {
			t.Fatalf("stale member still present: %+v", m)
		}
	}
}

func TestConcurrentWriters(t *testing.T) {
	nodes := startCluster(t, 3)
	exec(t, nodes[0], "CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER)")
	exec(t, nodes[0], "CREATE TABLE counter(id INTEGER PRIMARY KEY, n INTEGER)")
	exec(t, nodes[0], "INSERT INTO counter VALUES(1, 0)")
	const workers, each = 6, 15
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n := nodes[w%len(nodes)]
			ctx := ctxT(t)
			for i := 0; i < each; i++ {
				if i%3 == 0 {
					// Read-modify-write inside a transaction.
					tx, err := n.Begin(ctx, false)
					if err != nil {
						t.Error(err)
						return
					}
					rows, err := tx.Query(ctx, stmt("SELECT n FROM counter WHERE id = 1"))
					if err != nil {
						t.Error(err)
						return
					}
					row := make([]any, 1)
					_ = rows.Next(row)
					if _, err := tx.Exec(ctx, stmt("UPDATE counter SET n = ? WHERE id = 1", row[0].(int64)+1)); err != nil {
						t.Error(err)
						return
					}
					if err := tx.Commit(ctx); err != nil {
						t.Error(err)
						return
					}
					continue
				}
				if _, err := n.Execute(ctx, &command.Batch{Statements: []command.Statement{stmt("INSERT INTO t(n) VALUES(?)", int64(i))}}); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	for _, n := range nodes {
		if got := query(t, n, true, "SELECT count(*) FROM t")[0][0]; got != int64(workers*each*2/3) {
			t.Fatalf("%s rows: %v", n.ID(), got)
		}
		// No lost updates: transactions are serializable.
		if got := query(t, n, true, "SELECT n FROM counter")[0][0]; got != int64(workers*each/3) {
			t.Fatalf("%s counter: %v", n.ID(), got)
		}
	}
}

func TestBufferedRowsNil(t *testing.T) {
	r := newBufferedRows(nil)
	if err := r.Next(nil); err != io.EOF {
		t.Fatalf("got %v", err)
	}
	if len(r.Columns()) != 0 || len(r.DeclTypes()) != 0 || r.Close() != nil {
		t.Fatal("unexpected state")
	}
}

func TestMapRaftErr(t *testing.T) {
	if mapRaftErr(nil, "") != nil {
		t.Fatal("nil must map to nil")
	}
	if e := mapRaftErr(errors.New("x"), ""); e.Kind != command.ErrInternal {
		t.Fatalf("got %+v", e)
	}
}

func BenchmarkExecuteSingleNode(b *testing.B) {
	c := startCluster(b, 1)[0]
	exec(b, c, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
	batch := &command.Batch{Statements: []command.Statement{stmt("INSERT INTO t(v) VALUES(?)", "value")}}
	ctx := context.Background()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := c.Execute(ctx, batch); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkExecuteThreeNodesViaFollower(b *testing.B) {
	nodes := startCluster(b, 3)
	f := followerOf(b, nodes)
	exec(b, f, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
	batch := &command.Batch{Statements: []command.Statement{stmt("INSERT INTO t(v) VALUES(?)", "value")}}
	ctx := context.Background()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := f.Execute(ctx, batch); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// TestLocalReadAfterLeaderLoss covers the one case in which a local read
// cannot observe a write acknowledged on its node: the leader acknowledged
// the write and failed before telling the follower that it was committed,
// and there is no majority to elect a new leader. The first read waits,
// bounded by the apply timeout; later reads are served without waiting.
func TestLocalReadAfterLeaderLoss(t *testing.T) {
	nodes := startCluster(t, 2, func(c *Config) { c.ApplyTimeout = 300 * time.Millisecond })
	f := followerOf(t, nodes)
	exec(t, f, "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	if got := count(t, f, "t"); got != 0 {
		t.Fatalf("got %d", got)
	}
	if err := leaderOf(t, nodes).Close(); err != nil {
		t.Fatal(err)
	}
	// Pretend a write was acknowledged at an index the follower never
	// learns to be committed.
	pending := f.fsm.AppliedIndex() + 1000
	f.noteWrite(pending)
	read := func(ctx context.Context) (time.Duration, error) {
		start := time.Now()
		rows, err := f.Query(ctx, stmt("SELECT count(*) FROM t"), ReadOptions{})
		if err == nil {
			_ = rows.Close()
		}
		return time.Since(start), err
	}
	// A cancelled caller does not make the node give up on the write.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	_, _ = read(ctx)
	cancel()
	if f.writeIndex.Load() != pending {
		t.Fatal("a cancelled read must not clear the pending write")
	}
	if d, err := read(context.Background()); err != nil || d < 250*time.Millisecond {
		t.Fatalf("the first read should wait for the apply timeout, took %s (%v)", d, err)
	}
	if d, err := read(context.Background()); err != nil || d > 200*time.Millisecond {
		t.Fatalf("later reads must not wait again, took %s (%v)", d, err)
	}
}

// TestFreshReadErrors checks that a query served by the leader on behalf
// of a lagging follower reports SQL errors and handles writing queries the
// same way a local read does.
func TestFreshReadErrors(t *testing.T) {
	nodes := startCluster(t, 3)
	f := followerOf(t, nodes)
	exec(t, f, "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	behind := func() { f.noteWrite(f.fsm.AppliedIndex() + 1000) }
	behind()
	if _, err := f.Query(context.Background(), stmt("SELECT * FROM missing"), ReadOptions{}); !command.IsKind(err, command.ErrSQL) {
		t.Fatalf("got %v", err)
	}
	behind()
	rows, err := f.Query(context.Background(), stmt("INSERT INTO t VALUES(7) RETURNING id"), ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := drain(t, rows); len(got) != 1 || got[0][0].(int64) != 7 {
		t.Fatalf("got %v", got)
	}
	behind()
	if got := query(t, f, false, "SELECT count(*) FROM t")[0][0].(int64); got != 1 {
		t.Fatalf("got %d", got)
	}
}

// TestReadYourWritesOnFollower checks that a local read on a follower
// always observes the writes made through that follower.
func TestReadYourWritesOnFollower(t *testing.T) {
	nodes := startCluster(t, 3)
	f := followerOf(t, nodes)
	exec(t, f, "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	for i := 1; i <= 200; i++ {
		exec(t, f, "INSERT INTO t VALUES(?)", int64(i))
		if got := query(t, f, false, "SELECT count(*) FROM t")[0][0].(int64); got != int64(i) {
			t.Fatalf("after %d inserts the follower sees %d rows", i, got)
		}
	}
}
