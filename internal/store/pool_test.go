package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"os"
	"sync"
	"testing"

	"github.com/tpyle/msql/internal/command"
)

func idleCount(p *connPool) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.idle)
}

func TestPoolReusesConnections(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	p := s.h.read
	c1, err := p.get()
	if err != nil {
		t.Fatal(err)
	}
	p.put(c1, true)
	c2, err := p.get()
	if err != nil {
		t.Fatal(err)
	}
	if c1 != c2 {
		t.Fatal("an idle connection should be reused")
	}
	// A connection in an unknown state is not kept.
	p.put(c2, false)
	if idleCount(p) != 0 {
		t.Fatal("an unhealthy connection was pooled")
	}
	// No more than maxIdle connections are kept.
	var conns []driver.Conn
	for i := 0; i < p.maxIdle+3; i++ {
		c, err := p.get()
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
	}
	for _, c := range conns {
		p.put(c, true)
	}
	if got := idleCount(p); got != p.maxIdle {
		t.Fatalf("idle connections: %d, want %d", got, p.maxIdle)
	}
}

func TestPoolClose(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	mustApply(t, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY)"), stmt("INSERT INTO t VALUES(1), (2)"))
	rows, err := s.Query(context.Background(), stmt("SELECT id FROM t ORDER BY id"))
	if err != nil {
		t.Fatal(err)
	}
	p := s.h.read
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := p.get(); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
	// A result set opened before the close can still be read and closed;
	// its connection is closed rather than pooled.
	dest := make([]any, 1)
	if err := rows.Next(dest); err != nil || dest[0].(int64) != 1 {
		t.Fatalf("got %v, %v", dest, err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal("a second Close must do nothing")
	}
	if idleCount(p) != 0 {
		t.Fatal("a connection was pooled after close")
	}
	if _, err := s.Query(context.Background(), stmt("SELECT 1")); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
}

func TestRowsReturnConnection(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	mustApply(t, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"), stmt("INSERT INTO t VALUES(1, 'a'), (2, 'b')"))
	p := s.h.read
	ctx := context.Background()

	// A failed query gives its connection back.
	if _, err := s.Query(ctx, stmt("SELECT * FROM missing")); err == nil {
		t.Fatal("expected an error")
	}
	if _, err := s.Query(ctx, stmt("INSERT INTO t VALUES(3, 'c')")); !IsReadOnly(err) {
		t.Fatalf("got %v", err)
	}
	if got := idleCount(p); got != 1 {
		t.Fatalf("idle after failed queries: %d", got)
	}

	// Both ways of reading produce the same values.
	rows, err := s.Query(ctx, stmt("SELECT id, v FROM t ORDER BY id"))
	if err != nil {
		t.Fatal(err)
	}
	if idleCount(p) != 0 {
		t.Fatal("the connection must be held while rows are open")
	}
	if !rows.CanScan() {
		t.Fatal("the SQLite driver supports direct scanning")
	}
	var (
		id int64
		v  string
	)
	var got []string
	for {
		err := rows.NextRow()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := rows.ScanColumn(driver.ScanContext{}, 0, &id); err != nil {
			t.Fatal(err)
		}
		if err := rows.ScanColumn(driver.ScanContext{}, 1, &v); err != nil {
			t.Fatal(err)
		}
		got = append(got, v)
		if id != int64(len(got)) {
			t.Fatalf("id %d", id)
		}
	}
	_ = rows.Close()
	if len(got) != 2 || got[0] != "a" || got[1] != "b" || idleCount(p) != 1 {
		t.Fatalf("got %v, idle %d", got, idleCount(p))
	}

	rows, err = s.Query(ctx, stmt("SELECT id, v FROM t ORDER BY id"))
	if err != nil {
		t.Fatal(err)
	}
	buf, err := rows.Buffer()
	if err != nil || len(buf.Data) != 2 || buf.Data[1][1].S != "b" || buf.DeclTypes[0] != "INTEGER" || buf.Columns[1] != "v" {
		t.Fatalf("got %+v, %v", buf, err)
	}
	if idleCount(p) != 1 {
		t.Fatal("Buffer must return the connection")
	}
}

func TestBufferHonoursContext(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	ctx, cancel := context.WithCancel(context.Background())
	rows, err := s.Query(ctx, stmt("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 100000) SELECT x FROM c"))
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err := rows.Buffer(); !command.IsKind(err, command.ErrTimeout) {
		t.Fatalf("got %v", err)
	}
	// The connection is usable afterwards.
	rows, err = s.Query(context.Background(), stmt("SELECT 1"))
	if err != nil {
		t.Fatal(err)
	}
	if buf, err := rows.Buffer(); err != nil || buf.Data[0][0].I != 1 {
		t.Fatalf("got %+v, %v", buf, err)
	}
}

// TestReadSessionSnapshot checks that a read session, which now runs on a
// pooled driver connection, still observes one consistent state and gives
// the connection back in a clean state.
func TestReadSessionSnapshot(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	mustApply(t, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY)"), stmt("INSERT INTO t VALUES(1)"))
	ctx := context.Background()
	sess, err := s.BeginRead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	count := func() int64 {
		rows, err := sess.Query(ctx, stmt("SELECT count(*) FROM t"))
		if err != nil {
			t.Fatal(err)
		}
		return rows.Data[0][0].I
	}
	if count() != 1 {
		t.Fatal("initial count")
	}
	mustApply(t, s, stmt("INSERT INTO t VALUES(2)"))
	if count() != 1 {
		t.Fatal("a read session must not see later writes")
	}
	if _, err := sess.Query(ctx, stmt("INSERT INTO t VALUES(3)")); !IsReadOnly(err) {
		t.Fatalf("got %v", err)
	}
	if err := sess.End(); err != nil {
		t.Fatal(err)
	}
	if err := sess.End(); err != nil {
		t.Fatal("a second End must do nothing")
	}
	if _, err := sess.Query(ctx, stmt("SELECT 1")); err == nil {
		t.Fatal("expected an error after End")
	}
	// The pooled connection is out of the transaction: a new query on it
	// sees the latest data.
	rows, err := s.Query(ctx, stmt("SELECT count(*) FROM t"))
	if err != nil {
		t.Fatal(err)
	}
	if buf, err := rows.Buffer(); err != nil || buf.Data[0][0].I != 2 {
		t.Fatalf("got %+v, %v", buf, err)
	}
}

func TestPoolConcurrentReadersAndRestore(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	mustApply(t, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY)"), stmt("INSERT INTO t VALUES(1), (2), (3)"))
	snap := t.TempDir() + "/snap"
	if err := s.Snapshot(snap); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				rows, err := s.Query(context.Background(), stmt("SELECT count(*) FROM t"))
				if err != nil {
					t.Error(err)
					return
				}
				buf, err := rows.Buffer()
				if err != nil || buf.Data[0][0].I < 3 {
					t.Errorf("got %+v, %v", buf, err)
					return
				}
			}
		}()
	}
	// Writes and restores (which swap the pool) while readers run.
	for i := 0; i < 5; i++ {
		mustApply(t, s, stmt("INSERT INTO t(id) VALUES(?)", int64(100+i)))
		f, err := os.Open(snap)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Restore(f); err != nil {
			t.Fatal(err)
		}
		_ = f.Close()
	}
	close(stop)
	wg.Wait()
}
