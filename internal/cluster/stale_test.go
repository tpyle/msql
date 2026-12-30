package cluster

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/tpyle/msql/internal/command"
)

func TestIsStale(t *testing.T) {
	now := time.Unix(1000, 0)
	tests := []struct {
		name   string
		leader bool
		last   time.Time
		bound  time.Duration
		want   bool
	}{
		{"no bound", false, time.Time{}, 0, false},
		{"negative bound", false, time.Time{}, -time.Second, false},
		{"leader never stale", true, time.Time{}, time.Nanosecond, false},
		{"never contacted", false, time.Time{}, time.Hour, true},
		{"recent contact", false, now.Add(-time.Second), 2 * time.Second, false},
		{"exactly at the bound", false, now.Add(-time.Second), time.Second, false},
		{"just over the bound", false, now.Add(-time.Second - 1), time.Second, true},
		{"contact in the future", false, now.Add(time.Second), time.Second, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isStale(tc.leader, tc.last, now, tc.bound); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func BenchmarkIsStale(b *testing.B) {
	now := time.Now()
	last := now.Add(-time.Millisecond)
	for b.Loop() {
		isStale(false, last, now, time.Second)
	}
}

// replicaOf starts a non-voting node joined to the given cluster.
func replicaOf(t testing.TB, nodes []*Cluster, mutate ...func(*Config)) *Cluster {
	t.Helper()
	cfg := testConfig("replica")
	cfg.Join = []string{nodes[0].Addr()}
	cfg.NonVoter = true
	for _, m := range mutate {
		m(&cfg)
	}
	return start(t, cfg)
}

// TestBoundedStaleness checks that a replica within its bound reads
// locally and that one cut off from the leader refuses bounded reads
// quickly while unbounded reads keep working.
func TestBoundedStaleness(t *testing.T) {
	nodes := startCluster(t, 1)
	replica := replicaOf(t, nodes)
	exec(t, nodes[0], "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	exec(t, nodes[0], "INSERT INTO t VALUES(1)")
	bounded := ReadOptions{MaxStaleness: 2 * time.Second}
	eventually(t, "the replica to catch up", func() bool {
		rows, err := replica.Query(ctxT(t), stmt("SELECT count(*) FROM t"), bounded)
		if err != nil {
			return false
		}
		return drain(t, rows)[0][0].(int64) == 1
	})
	if age, ok := replica.LeaderContact(); !ok || age > time.Second {
		t.Fatalf("replica contact: %s, %v", age, ok)
	}
	if age, ok := nodes[0].LeaderContact(); !ok || age != 0 {
		t.Fatalf("leader contact: %s, %v", age, ok)
	}
	// In contact, a bounded read is a local one: it is streamed, not
	// buffered from a reply of the leader.
	rows, err := replica.Query(ctxT(t), stmt("SELECT id FROM t"), bounded)
	if err != nil {
		t.Fatal(err)
	}
	if _, buffered := rows.(*bufferedRows); buffered {
		t.Fatal("a read within the bound must be served locally")
	}
	_ = rows.Close()
	tx, err := replica.BeginRead(ctxT(t), bounded.MaxStaleness)
	if err != nil {
		t.Fatal(err)
	}
	_ = tx.Rollback()

	if err := nodes[0].Close(); err != nil {
		t.Fatal(err)
	}
	short := ReadOptions{MaxStaleness: 300 * time.Millisecond}
	eventually(t, "the replica to become stale", func() bool {
		_, err := replica.Query(context.Background(), stmt("SELECT 1"), short)
		return command.IsKind(err, command.ErrStale)
	})
	// Once the leader is known to be gone, refusing takes no time.
	eventually(t, "the replica to forget the leader", func() bool {
		_, addr := replica.Leader()
		return addr == ""
	})
	began := time.Now()
	if _, err := replica.Query(context.Background(), stmt("SELECT 1"), short); !command.IsKind(err, command.ErrStale) {
		t.Fatalf("got %v", err)
	}
	if _, err := replica.BeginRead(context.Background(), short.MaxStaleness); !command.IsKind(err, command.ErrStale) {
		t.Fatalf("got %v", err)
	}
	if d := time.Since(began); d > time.Second {
		t.Fatalf("refusing stale reads took %s", d)
	}
	if got := count(t, replica, "t"); got != 1 {
		t.Fatalf("an unbounded read must still work, got %d", got)
	}
	tx, err = replica.Begin(context.Background(), true)
	if err != nil {
		t.Fatalf("an unbounded read-only transaction must still work: %v", err)
	}
	_ = tx.Rollback()
	if _, ok := replica.LeaderContact(); !ok {
		t.Fatal("contact was made earlier")
	}
}

// TestStaleReadServedByLeader checks that a node over its bound that can
// still reach the leader gets the leader's answer, including SQL errors
// and statements that turn out to write.
func TestStaleReadServedByLeader(t *testing.T) {
	nodes := startCluster(t, 3)
	f := followerOf(t, nodes)
	exec(t, f, "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	// No follower is ever within a nanosecond of its last contact.
	always := ReadOptions{MaxStaleness: time.Nanosecond}
	for i := 1; i <= 20; i++ {
		exec(t, leaderOf(t, nodes), "INSERT INTO t VALUES(?)", int64(i))
		rows, err := f.Query(ctxT(t), stmt("SELECT count(*) FROM t"), always)
		if err != nil {
			t.Fatal(err)
		}
		if _, buffered := rows.(*bufferedRows); !buffered {
			t.Fatal("expected the leader's reply")
		}
		if got := drain(t, rows)[0][0].(int64); got != int64(i) {
			t.Fatalf("after %d inserts the leader reported %d", i, got)
		}
	}
	if _, err := f.Query(ctxT(t), stmt("SELECT * FROM missing"), always); !command.IsKind(err, command.ErrSQL) {
		t.Fatalf("got %v", err)
	}
	rows, err := f.Query(ctxT(t), stmt("INSERT INTO t VALUES(100) RETURNING id"), always)
	if err != nil {
		t.Fatal(err)
	}
	if got := drain(t, rows); len(got) != 1 || got[0][0].(int64) != 100 {
		t.Fatalf("got %v", got)
	}
	// The leader itself is never stale.
	rows, err = leaderOf(t, nodes).Query(ctxT(t), stmt("SELECT 1"), always)
	if err != nil {
		t.Fatal(err)
	}
	if _, buffered := rows.(*bufferedRows); buffered {
		t.Fatal("the leader must read locally")
	}
	_ = rows.Close()
	if _, err := f.BeginRead(ctxT(t), time.Nanosecond); !command.IsKind(err, command.ErrStale) {
		t.Fatalf("got %v", err)
	}
}

func TestStaleReadClosed(t *testing.T) {
	c := start(t, func() Config { cfg := testConfig("n0"); cfg.Bootstrap = true; return cfg }())
	_ = c.Close()
	if _, err := c.BeginRead(context.Background(), time.Second); !command.IsKind(err, command.ErrClosed) {
		t.Fatalf("got %v", err)
	}
}

// TestStaleReadFollowsRedirect checks that a stale read sent to a node
// that is not the leader is answered by the leader that node names.
func TestStaleReadFollowsRedirect(t *testing.T) {
	nodes := startCluster(t, 3)
	leader := leaderOf(t, nodes)
	var followers []*Cluster
	for _, n := range nodes {
		if n != leader {
			followers = append(followers, n)
		}
	}
	exec(t, leader, "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	exec(t, leader, "INSERT INTO t VALUES(1)")
	// The other follower knows the leader and says so.
	eventually(t, "the follower to know the leader", func() bool {
		_, addr := followers[1].Leader()
		return addr == leader.Addr()
	})
	rows, err := followers[0].staleReadFrom(ctxT(t), followers[1].Addr(), stmt("SELECT count(*) FROM t"), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got := drain(t, rows)[0][0].(int64); got != 1 {
		t.Fatalf("got %d", got)
	}
}

// TestStaleReadGivesUpOnSilentLeader checks that a stale read does not
// wait for its deadline on a node that accepts connections and never
// answers, once Raft no longer takes that node for the leader.
func TestStaleReadGivesUpOnSilentLeader(t *testing.T) {
	nodes := startCluster(t, 2)
	f := followerOf(t, nodes)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			defer func() { _ = conn.Close() }()
		}
	}()
	began := time.Now()
	_, err = f.staleReadFrom(context.Background(), ln.Addr().String(), stmt("SELECT 1"), time.Second)
	if !command.IsKind(err, command.ErrStale) {
		t.Fatalf("got %v", err)
	}
	if d := time.Since(began); d > 2*time.Second {
		t.Fatalf("giving up took %s, the apply timeout is %s", d, f.cfg.ApplyTimeout)
	}
}

// TestStaleWriteIsNotRefused checks that a statement that writes is not
// held to the staleness bound: on a node that is cut off it waits for a
// leader like any write instead of failing as an outdated read.
func TestStaleWriteIsNotRefused(t *testing.T) {
	nodes := startCluster(t, 1)
	replica := replicaOf(t, nodes)
	exec(t, nodes[0], "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	eventually(t, "the replica to have the table", func() bool {
		_, err := replica.Query(ctxT(t), stmt("SELECT count(*) FROM t"), ReadOptions{})
		return err == nil
	})
	if err := nodes[0].Close(); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the replica to forget the leader", func() bool {
		_, addr := replica.Leader()
		return addr == ""
	})
	bounded := ReadOptions{MaxStaleness: 100 * time.Millisecond}
	if _, err := replica.Query(context.Background(), stmt("SELECT count(*) FROM t"), bounded); !command.IsKind(err, command.ErrStale) {
		t.Fatalf("read: got %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	began := time.Now()
	_, err := replica.Query(ctx, stmt("INSERT INTO t VALUES(1) RETURNING id"), bounded)
	if !command.IsKind(err, command.ErrNoLeader) {
		t.Fatalf("write: got %v", err)
	}
	if d := time.Since(began); d < 250*time.Millisecond {
		t.Fatalf("the write gave up after %s without waiting for a leader", d)
	}
	if _, err := replica.Query(context.Background(), stmt("SELECT * FROM missing"), bounded); !command.IsKind(err, command.ErrSQL) {
		t.Fatalf("invalid statement: got %v", err)
	}
}
