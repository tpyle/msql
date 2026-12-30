package msql

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The benchmarks in this file cover the main paths of the library in the
// configurations that matter in production: in memory (CPU cost only) and
// on disk (every write waits for the Raft log to be synced), on one node
// and on three, through the leader and through a follower.

// benchCluster starts size nodes. With disk set each node keeps its Raft
// log on disk like a production node.
func benchCluster(b *testing.B, size int, disk bool) []*Node {
	b.Helper()
	dir := b.TempDir()
	optsFor := func(id string, extra ...Option) []Option {
		if !disk {
			return testOpts(id, extra...)
		}
		return append([]Option{
			WithNodeID(id),
			WithDataDir(filepath.Join(dir, id)),
			WithBindAddr("127.0.0.1:0"),
			WithSharedSecret("test"),
			WithLogger(quiet),
			WithHeartbeatTimeout(150 * time.Millisecond),
			WithElectionTimeout(150 * time.Millisecond),
			WithJoinTimeout(20 * time.Second),
		}, extra...)
	}
	first := open(b, optsFor("n0", WithBootstrap())...)
	if err := first.WaitForLeader(testCtx(b)); err != nil {
		b.Fatal(err)
	}
	nodes := []*Node{first}
	for i := 1; i < size; i++ {
		nodes = append(nodes, open(b, optsFor(fmt.Sprintf("n%d", i), WithJoin(first.Addr()))...))
	}
	return nodes
}

func benchLeader(b *testing.B, nodes []*Node) *Node {
	b.Helper()
	for _, n := range nodes {
		if n.IsLeader() {
			return n
		}
	}
	b.Fatal("no leader")
	return nil
}

func benchSchema(b *testing.B, db *sql.DB, rows int) {
	b.Helper()
	mustExec(b, db, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT, n INTEGER)")
	for i := 0; i < rows; i += 100 {
		tx, err := db.Begin()
		if err != nil {
			b.Fatal(err)
		}
		for j := i; j < i+100 && j < rows; j++ {
			if _, err := tx.Exec("INSERT INTO t(v, n) VALUES(?, ?)", fmt.Sprintf("value-%d", j), j); err != nil {
				b.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
	}
}

// benchInsert runs single statement inserts from the given number of
// concurrent clients.
func benchInsert(b *testing.B, db *sql.DB, clients int) {
	b.Helper()
	const q = "INSERT INTO t(v, n) VALUES(?, ?)"
	db.SetMaxOpenConns(clients)
	b.ReportAllocs()
	b.ResetTimer()
	var next atomic.Int64
	var wg sync.WaitGroup
	for range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for next.Add(1) <= int64(b.N) {
				if _, err := db.Exec(q, "value", 7); err != nil {
					b.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

// BenchmarkWrite measures single statement writes: in memory and on disk,
// on one node and on three, through the leader and through a follower, and
// with different numbers of concurrent clients. On disk every write waits
// for the Raft log to be synced, and concurrent writes share a sync.
func BenchmarkWrite(b *testing.B) {
	for _, tc := range []struct {
		name     string
		size     int
		disk     bool
		follower bool
	}{
		{"mem/1node", 1, false, false},
		{"mem/3nodes/leader", 3, false, false},
		{"mem/3nodes/follower", 3, false, true},
		{"disk/1node", 1, true, false},
		{"disk/3nodes/leader", 3, true, false},
		{"disk/3nodes/follower", 3, true, true},
	} {
		for _, clients := range []int{1, 16, 256} {
			b.Run(fmt.Sprintf("%s/clients=%d", tc.name, clients), func(b *testing.B) {
				nodes := benchCluster(b, tc.size, tc.disk)
				n := benchLeader(b, nodes)
				if tc.follower {
					n = follower(b, nodes)
				}
				benchSchema(b, n.DB(), 0)
				benchInsert(b, n.DB(), clients)
			})
		}
	}
}

// BenchmarkRead measures queries on one node of a three node cluster.
func BenchmarkRead(b *testing.B) {
	nodes := benchCluster(b, 3, false)
	f := follower(b, nodes)
	benchSchema(b, f.DB(), 1000)
	// Wait until the follower has everything.
	if n := scanInt(b, linear(b), f.DB(), "SELECT count(*) FROM t"); n != 1000 {
		b.Fatalf("rows: %d", n)
	}
	leader := benchLeader(b, nodes)

	point := func(db *sql.DB, ctx context.Context) func(b *testing.B) {
		return func(b *testing.B) {
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				var v string
				for pb.Next() {
					if err := db.QueryRowContext(ctx, "SELECT v FROM t WHERE id = ?", 500).Scan(&v); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
	scan := func(db *sql.DB, ctx context.Context) func(b *testing.B) {
		return func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rows, err := db.QueryContext(ctx, "SELECT id, v, n FROM t")
				if err != nil {
					b.Fatal(err)
				}
				var (
					id, n int
					v     string
				)
				count := 0
				for rows.Next() {
					if err := rows.Scan(&id, &v, &n); err != nil {
						b.Fatal(err)
					}
					count++
				}
				_ = rows.Close()
				if count != 1000 {
					b.Fatalf("rows: %d", count)
				}
			}
		}
	}
	local := context.Background()
	strong := WithConsistency(context.Background(), ReadLinearizable)
	b.Run("point/local", point(f.DB(), local))
	b.Run("point/linearizable/leader", point(leader.DB(), strong))
	b.Run("point/linearizable/follower", point(f.DB(), strong))
	b.Run("scan1000/local", scan(f.DB(), local))
	b.Run("scan1000/linearizable/follower", scan(f.DB(), strong))
}

// BenchmarkWriteThenRead measures a write followed by a read of it on the
// same node, the pattern of a request handler that returns what it stored.
func BenchmarkWriteThenRead(b *testing.B) {
	for _, tc := range []struct {
		name     string
		follower bool
	}{{"leader", false}, {"follower", true}} {
		b.Run(tc.name, func(b *testing.B) {
			nodes := benchCluster(b, 3, false)
			n := benchLeader(b, nodes)
			if tc.follower {
				n = follower(b, nodes)
			}
			db := n.DB()
			benchSchema(b, db, 0)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				res, err := db.Exec("INSERT INTO t(v, n) VALUES(?, ?)", "value", i)
				if err != nil {
					b.Fatal(err)
				}
				id, _ := res.LastInsertId()
				var got int
				if err := db.QueryRow("SELECT n FROM t WHERE id = ?", id).Scan(&got); err != nil || got != i {
					b.Fatalf("read back %d, want %d: %v", got, i, err)
				}
			}
		})
	}
}

// BenchmarkTx measures an interactive transaction with a read and two
// writes.
func BenchmarkTx(b *testing.B) {
	for _, tc := range []struct {
		name     string
		follower bool
	}{{"leader", false}, {"follower", true}} {
		b.Run(tc.name, func(b *testing.B) {
			nodes := benchCluster(b, 3, false)
			n := benchLeader(b, nodes)
			if tc.follower {
				n = follower(b, nodes)
			}
			db := n.DB()
			benchSchema(b, db, 100)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				tx, err := db.Begin()
				if err != nil {
					b.Fatal(err)
				}
				var c int
				if err := tx.QueryRow("SELECT n FROM t WHERE id = ?", 50).Scan(&c); err != nil {
					b.Fatal(err)
				}
				if _, err := tx.Exec("UPDATE t SET n = ? WHERE id = ?", c+1, 50); err != nil {
					b.Fatal(err)
				}
				if _, err := tx.Exec("INSERT INTO t(v, n) VALUES(?, ?)", "value", c); err != nil {
					b.Fatal(err)
				}
				if err := tx.Commit(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkExecBatch measures a two statement atomic batch on one node.
func BenchmarkExecBatch(b *testing.B) {
	n := open(b, testOpts("n0", WithBootstrap())...)
	ctx := testCtx(b)
	if err := n.WaitForLeader(ctx); err != nil {
		b.Fatal(err)
	}
	if _, err := n.DB().ExecContext(ctx, "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)"); err != nil {
		b.Fatal(err)
	}
	i := 0
	for b.Loop() {
		i++
		if _, err := n.ExecBatch(ctx,
			Statement{SQL: "INSERT INTO t VALUES(?, 0)", Args: []any{i}},
			Statement{SQL: "UPDATE t SET v = v + 1 WHERE id = ?", Args: []any{i}},
		); err != nil {
			b.Fatal(err)
		}
	}
}
