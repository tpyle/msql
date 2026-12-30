package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"os"
	"sync"
	"testing"
	"time"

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
	var conns []*conn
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

// TestRestoreKeepsFilesForOpenReaders checks that a read connection taken
// from the pool before a restore can still be used afterwards. Such a
// connection opens the write-ahead log on its first query, for which
// SQLite looks the database file up by name, so the replaced database
// must stay on disk until its last connection is closed.
func TestRestoreKeepsFilesForOpenReaders(t *testing.T) {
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
	old, err := s.handles()
	if err != nil {
		t.Fatal(err)
	}
	c, err := old.read.get()
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(snap)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if err := s.Restore(f); err != nil {
		t.Fatal(err)
	}
	// The replaced handles are closed in the background.
	waitFor(t, "the old pool to close", func() bool {
		old.read.mu.Lock()
		defer old.read.mu.Unlock()
		return old.read.closed
	})
	time.Sleep(50 * time.Millisecond)
	if _, err := os.Stat(old.path); err != nil {
		t.Fatalf("the replaced database was removed while a connection was open: %v", err)
	}
	rows, err := queryConn(context.Background(), c, stmt("SELECT count(*) FROM t"), func(healthy bool) { old.read.put(c, healthy) })
	if err != nil {
		t.Fatal(err)
	}
	if buf, err := rows.Buffer(); err != nil || buf.Data[0][0].I != 3 {
		t.Fatalf("got %+v, %v", buf, err)
	}
	waitFor(t, "the replaced database to be removed", func() bool {
		_, err := os.Stat(old.path)
		return os.IsNotExist(err)
	})
}

func waitFor(t *testing.T, what string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func isDrained(p *connPool) bool {
	select {
	case <-p.drained:
		return true
	default:
		return false
	}
}

// TestPoolDrained checks that a closed pool reports being drained exactly
// when its last connection, idle or in use, is gone.
func TestPoolDrained(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	p := newConnPool(s.h.aux.Driver(), dsn(s.h.path, true))
	var conns []*conn
	for range 3 {
		c, err := p.get()
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
	}
	p.put(conns[0], true)  // stays idle
	p.put(conns[1], false) // closed on return
	if p.live != 2 || isDrained(p) {
		t.Fatalf("live %d, drained %v", p.live, isDrained(p))
	}
	p.close()
	if p.live != 1 || isDrained(p) {
		t.Fatalf("a connection is still in use: live %d, drained %v", p.live, isDrained(p))
	}
	p.close() // a second close changes nothing
	if _, err := p.get(); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
	p.put(conns[2], true)
	if p.live != 0 || !isDrained(p) {
		t.Fatalf("live %d, drained %v", p.live, isDrained(p))
	}

	// A pool without connections is drained as soon as it is closed, and
	// a failed open does not count as a connection.
	bad := newConnPool(s.h.aux.Driver(), "file:"+t.TempDir()+"/missing/db?mode=ro")
	if _, err := bad.get(); err == nil {
		t.Fatal("opening a database in a missing directory must fail")
	}
	if bad.live != 0 {
		t.Fatalf("live %d after a failed open", bad.live)
	}
	bad.close()
	if !isDrained(bad) {
		t.Fatal("an empty pool must be drained once closed")
	}
}

// TestReadConnClosedPool checks that a closed pool of the current database
// ends a read instead of being retried forever.
func TestReadConnClosedPool(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	s.h.read.close()
	if _, _, err := s.readConn(); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
	if _, err := s.Query(context.Background(), stmt("SELECT 1")); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
	if _, err := s.BeginRead(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
}

// TestCloseRemovesFilesAfterReaders checks that closing the store does not
// wait for a result set that is still open, and that the files go away
// once it is closed.
func TestCloseRemovesFilesAfterReaders(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	mustApply(t, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY)"), stmt("INSERT INTO t VALUES(1)"))
	path := s.h.path
	rows, err := s.Query(context.Background(), stmt("SELECT id FROM t"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("the database must stay while a result set is open: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the database to be removed", func() bool {
		_, err := os.Stat(path)
		return os.IsNotExist(err)
	})

	// Without readers the files are gone when Close returns.
	s, err = Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path = s.h.path
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("got %v", err)
	}
}

// TestReopenSurvivesLateReader checks that a result set left open across
// Close cannot delete the files of a store opened later in the same
// directory: the files of the closed store are removed only when the
// result set is closed, by which time the directory has a new owner.
func TestReopenSurvivesLateReader(t *testing.T) {
	dir := t.TempDir()
	first, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	mustApply(t, first, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY)"), stmt("INSERT INTO t VALUES(1)"))
	rows, err := first.Query(context.Background(), stmt("SELECT id FROM t"))
	if err != nil {
		t.Fatal(err)
	}
	firstPool := first.h.read
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = second.Close() }()
	mustApply(t, second, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY)"), stmt("INSERT INTO t VALUES(1), (2)"))
	if first.h.path == second.h.path {
		t.Fatal("two stores must not share a file name")
	}

	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	<-firstPool.drained
	time.Sleep(50 * time.Millisecond) // let the delayed removal run
	if _, err := os.Stat(second.h.path); err != nil {
		t.Fatalf("the new store lost its database: %v", err)
	}
	// A connection opened now must see the data, not an empty database.
	for range second.h.read.maxIdle + 2 {
		c, err := second.h.read.get()
		if err != nil {
			t.Fatal(err)
		}
		defer second.h.read.put(c, true)
		r, err := queryConn(context.Background(), c, stmt("SELECT count(*) FROM t"), func(bool) {})
		if err != nil {
			t.Fatal(err)
		}
		if buf, err := r.Buffer(); err != nil || buf.Data[0][0].I != 2 {
			t.Fatalf("got %+v, %v", buf, err)
		}
	}
}
