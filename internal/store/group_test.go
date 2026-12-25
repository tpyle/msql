package store

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/tpyle/msql/internal/command"
)

// groupSchema has something of everything that makes a statement fail, and
// of everything that could make the outcome of a batch depend on the
// transaction it runs in.
var groupSchema = []string{
	"CREATE TABLE p(id INTEGER PRIMARY KEY, v TEXT UNIQUE)",
	"CREATE TABLE c(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id), n INTEGER CHECK(n >= 0))",
	"CREATE TABLE log(id INTEGER PRIMARY KEY AUTOINCREMENT, msg TEXT)",
	"CREATE TRIGGER c_boom AFTER INSERT ON c WHEN new.n = 99 BEGIN SELECT RAISE(ROLLBACK, 'boom'); END",
	"CREATE TRIGGER c_log AFTER INSERT ON c BEGIN INSERT INTO log(msg) VALUES('c ' || new.id); END",
}

// deferredSchema adds a table whose foreign key is only checked on COMMIT.
const deferredSchema = "CREATE TABLE IF NOT EXISTS d(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED)"

// randomStatement returns a data modification statement that fails fairly
// often, in every way a statement can.
func randomStatement(r *rand.Rand, deferred bool) command.Statement {
	key := func() string { return fmt.Sprintf("k%d", r.IntN(12)) }
	id := func() int64 { return int64(r.IntN(12) + 1) }
	kinds := 12
	if deferred {
		kinds = 14
	}
	switch r.IntN(kinds) {
	case 0, 1:
		return stmt("INSERT INTO p(v) VALUES(?)", key())
	case 2:
		return stmt("INSERT OR ROLLBACK INTO p(v) VALUES(?)", key())
	case 3:
		return stmt("INSERT OR REPLACE INTO p(id, v) VALUES(?, ?)", id(), key())
	case 4:
		// Keeps the rows before the failing one.
		return stmt("INSERT OR FAIL INTO p(v) VALUES(?), (?), (?)", key(), key(), key())
	case 5, 6:
		return stmt("INSERT INTO c(pid, n) VALUES(?, ?)", id(), int64(r.IntN(5)-1))
	case 7:
		return stmt("INSERT INTO c(pid, n) VALUES(?, 99)", id())
	case 8:
		return stmt("UPDATE p SET v = ? WHERE id = ?", key(), id())
	case 9:
		return stmt("DELETE FROM p WHERE id = ?", id())
	case 10:
		return qstmt("INSERT INTO p(v) VALUES(?) RETURNING id, v", key())
	case 11:
		return stmt("DELETE FROM c WHERE id = ?", id())
	case 12:
		return stmt("INSERT INTO d(pid) VALUES(?)", id())
	default:
		return stmt("DELETE FROM d WHERE id = ?", id())
	}
}

func randomBatches(r *rand.Rand, n int, deferredAt int) []*command.Batch {
	out := make([]*command.Batch, 0, n)
	deferred := false
	for i := 0; i < n; i++ {
		if i == deferredAt {
			deferred = true
			out = append(out, &command.Batch{Statements: []command.Statement{stmt(deferredSchema)}})
			continue
		}
		b := &command.Batch{}
		switch k := r.IntN(10); {
		case k == 0:
			// Not a plain data modification: never shares a transaction.
			b.Statements = []command.Statement{stmt("CREATE TABLE IF NOT EXISTS other(id INTEGER PRIMARY KEY)")}
		case k <= 3:
			for range 2 + r.IntN(3) {
				b.Statements = append(b.Statements, randomStatement(r, deferred))
			}
		default:
			b.Statements = []command.Statement{randomStatement(r, deferred)}
		}
		out = append(out, b)
	}
	return out
}

// dump returns the whole contents of the database as text.
func dump(t *testing.T, s *Store) string {
	t.Helper()
	var sb strings.Builder
	for _, q := range []string{
		"SELECT name, sql FROM sqlite_schema ORDER BY name",
		"SELECT * FROM p ORDER BY id", "SELECT * FROM c ORDER BY id",
		"SELECT * FROM log ORDER BY id", "SELECT * FROM sqlite_sequence ORDER BY name",
	} {
		fmt.Fprintf(&sb, "%s\n%v\n", q, queryAll(t, s, q))
	}
	if n := queryAll(t, s, "SELECT count(*) FROM sqlite_schema WHERE name = 'd'"); n[0][0] == int64(1) {
		fmt.Fprintf(&sb, "d\n%v\n", queryAll(t, s, "SELECT * FROM d ORDER BY id"))
	}
	return sb.String()
}

// normalize clears the parts of a response that SQLite does not define: it
// reports the row ID of the connection's most recent insert and the row
// count of its most recent modification, whichever statement those were,
// and a failed insert counts. Giving up a shared transaction runs earlier
// batches a second time, after the failed one.
func normalize(b *command.Batch, resp *command.Response) {
	for i := range resp.Results {
		r := &resp.Results[i].Result
		word := strings.ToUpper(leadingWord(b.Statements[i].SQL))
		if !standalone(b.Statements[i].SQL) {
			r.RowsAffected = 0
		}
		if (word != "INSERT" && word != "REPLACE") || r.RowsAffected == 0 {
			r.LastInsertID = 0
		}
	}
}

// TestApplyAllMatchesApply is the property the replicated log relies on:
// however committed batches happen to be grouped on a node, every batch has
// the outcome it has when applied alone, so all nodes end up identical.
func TestApplyAllMatchesApply(t *testing.T) {
	var grouped, regrouped uint64
	for seed := uint64(1); seed <= 40; seed++ {
		r := rand.New(rand.NewPCG(seed, 7))
		deferredAt := -1
		if seed%4 == 0 {
			deferredAt = 60
		}
		batches := randomBatches(r, 160, deferredAt)

		one, all := open(t), open(t)
		for _, s := range []*Store{one, all} {
			for _, q := range groupSchema {
				mustApply(t, s, stmt(q))
			}
		}
		want := make([]*command.Response, len(batches))
		for i, b := range batches {
			want[i] = one.Apply(b)
		}
		var got []*command.Response
		for i := 0; i < len(batches); {
			n := min(1+r.IntN(9), len(batches)-i)
			got = append(got, all.ApplyAll(batches[i:i+n])...)
			i += n
		}
		for i := range want {
			normalize(batches[i], want[i])
			normalize(batches[i], got[i])
			if !reflect.DeepEqual(want[i], got[i]) {
				t.Fatalf("seed %d: batch %d (%+v):\n alone   %+v (err %v)\n grouped %+v (err %v)",
					seed, i, batches[i].Statements, want[i], want[i].Err, got[i], got[i].Err)
			}
		}
		if a, b := dump(t, one), dump(t, all); a != b {
			t.Fatalf("seed %d: databases differ:\n alone:\n%s\n grouped:\n%s", seed, a, b)
		}
		if one.grouped.Load() != 0 {
			t.Fatal("Apply must not group")
		}
		grouped += all.grouped.Load()
		regrouped += all.regrouped.Load()
		_ = one.Close()
		_ = all.Close()
	}
	// The test is only worth something if both paths were taken.
	if grouped < 1000 || regrouped < 50 {
		t.Fatalf("grouped %d batches, gave up %d times", grouped, regrouped)
	}
}

func batchOf(stmts ...command.Statement) *command.Batch {
	return &command.Batch{Statements: stmts}
}

func TestApplyAllGroups(t *testing.T) {
	s := open(t)
	mustApply(t, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT UNIQUE)"))
	resps := s.ApplyAll([]*command.Batch{
		batchOf(stmt("INSERT INTO t(v) VALUES('a')")),
		batchOf(stmt("INSERT INTO t(v) VALUES('a')")),                                       // fails alone
		batchOf(stmt("INSERT INTO t(v) VALUES('b')"), stmt("INSERT INTO t(v) VALUES('a')")), // undone as a whole
		batchOf(stmt("INSERT INTO t(v) VALUES('c')"), qstmt("UPDATE t SET v = 'd' WHERE v = 'c' RETURNING id")),
	})
	if s.grouped.Load() != 4 || s.regrouped.Load() != 0 {
		t.Fatalf("grouped %d, gave up %d", s.grouped.Load(), s.regrouped.Load())
	}
	if resps[0].Err != nil || resps[0].Results[0].Result.LastInsertID != 1 {
		t.Fatalf("first: %+v", resps[0])
	}
	if resps[1].Err == nil || resps[2].Err == nil {
		t.Fatalf("expected failures: %+v %+v", resps[1], resps[2])
	}
	if resps[3].Err != nil || len(resps[3].Results) != 2 || len(resps[3].Results[1].Rows.Data) != 1 {
		t.Fatalf("last: %+v (%v)", resps[3], resps[3].Err)
	}
	if got := fmt.Sprint(queryAll(t, s, "SELECT v FROM t ORDER BY id")); got != "[[a] [d]]" {
		t.Fatalf("contents: %s", got)
	}
}

func TestApplyAllDoesNotGroup(t *testing.T) {
	insert := func(v string) *command.Batch { return batchOf(stmt("INSERT INTO t(v) VALUES(?)", v)) }
	t.Run("single batch", func(t *testing.T) {
		s := open(t)
		mustApply(t, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT UNIQUE)"))
		if resps := s.ApplyAll([]*command.Batch{insert("a")}); resps[0].Err != nil {
			t.Fatal(resps[0].Err)
		}
		if len(s.ApplyAll(nil)) != 0 || s.grouped.Load() != 0 {
			t.Fatal("nothing to group")
		}
	})
	t.Run("other statements split groups", func(t *testing.T) {
		s := open(t)
		mustApply(t, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT UNIQUE)"))
		resps := s.ApplyAll([]*command.Batch{
			insert("a"), insert("b"),
			batchOf(stmt("CREATE TABLE u(id INTEGER PRIMARY KEY)")),
			insert("c"),
			batchOf(stmt("WITH x(v) AS (VALUES('d')) INSERT INTO t(v) SELECT v FROM x")),
			insert("e"), insert("f"), insert("g"),
		})
		for i, r := range resps {
			if r.Err != nil {
				t.Fatalf("batch %d: %v", i, r.Err)
			}
		}
		if s.grouped.Load() != 5 {
			t.Fatalf("grouped %d", s.grouped.Load())
		}
		if got := queryAll(t, s, "SELECT count(*) FROM t"); got[0][0] != int64(7) {
			t.Fatalf("rows: %v", got)
		}
	})
	t.Run("statement that rolls the transaction back", func(t *testing.T) {
		s := open(t)
		mustApply(t, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT UNIQUE)"))
		resps := s.ApplyAll([]*command.Batch{
			insert("a"),
			batchOf(stmt("INSERT OR ROLLBACK INTO t(v) VALUES('a')")),
			insert("b"),
		})
		if resps[0].Err != nil || resps[1].Err == nil || resps[2].Err != nil {
			t.Fatalf("responses: %v %v %v", resps[0].Err, resps[1].Err, resps[2].Err)
		}
		if s.grouped.Load() != 0 || s.regrouped.Load() != 1 {
			t.Fatalf("grouped %d, gave up %d", s.grouped.Load(), s.regrouped.Load())
		}
		// The first batch survived the rollback of the shared transaction.
		if got := fmt.Sprint(queryAll(t, s, "SELECT id, v FROM t ORDER BY id")); got != "[[1 a] [2 b]]" {
			t.Fatalf("contents: %s", got)
		}
	})
	t.Run("deferred foreign key", func(t *testing.T) {
		s := open(t)
		mustApply(t, s, stmt("CREATE TABLE p(id INTEGER PRIMARY KEY)"))
		group := func() []*command.Response {
			// Alone, the first batch fails on COMMIT. In a shared
			// transaction the second would make it valid.
			return s.ApplyAll([]*command.Batch{
				batchOf(stmt("INSERT INTO d(pid) VALUES(1)")),
				batchOf(stmt("INSERT INTO p(id) VALUES(1)")),
			})
		}
		mustApply(t, s, stmt("CREATE TABLE d(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id))"))
		if resps := group(); resps[0].Err == nil || s.grouped.Load() != 2 {
			t.Fatalf("immediate foreign key: %v, grouped %d", resps[0].Err, s.grouped.Load())
		}
		mustApply(t, s, stmt("DELETE FROM p"), stmt("DROP TABLE d"))
		mustApply(t, s, stmt("CREATE TABLE d(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id) deferrable initially Deferred)"))
		resps := group()
		if resps[0].Err == nil || resps[1].Err != nil {
			t.Fatalf("deferred foreign key: %v %v", resps[0].Err, resps[1].Err)
		}
		if s.grouped.Load() != 2 {
			t.Fatal("batches must not share a transaction while a deferred foreign key exists")
		}
		if got := queryAll(t, s, "SELECT count(*) FROM d"); got[0][0] != int64(0) {
			t.Fatalf("rows: %v", got)
		}
		// Grouping resumes once the constraint is gone.
		mustApply(t, s, stmt("DROP TABLE d"))
		mustApply(t, s, stmt("CREATE TABLE d(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id))"))
		if group(); s.grouped.Load() != 4 {
			t.Fatalf("grouped %d", s.grouped.Load())
		}
	})
	t.Run("restored database", func(t *testing.T) {
		src := open(t)
		mustApply(t, src, stmt("CREATE TABLE p(id INTEGER PRIMARY KEY)"))
		mustApply(t, src, stmt("CREATE TABLE d(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED)"))
		dst := open(t)
		mustApply(t, dst, stmt("CREATE TABLE p(id INTEGER PRIMARY KEY)"))
		// dst now knows its schema has no deferred foreign key.
		dst.ApplyAll([]*command.Batch{batchOf(stmt("INSERT INTO p VALUES(7)")), batchOf(stmt("INSERT INTO p VALUES(8)"))})
		if dst.grouped.Load() != 2 {
			t.Fatal("expected a group")
		}
		copyStore(t, src, dst)
		resps := dst.ApplyAll([]*command.Batch{
			batchOf(stmt("INSERT INTO d(pid) VALUES(1)")),
			batchOf(stmt("INSERT INTO p(id) VALUES(1)")),
		})
		if resps[0].Err == nil || dst.grouped.Load() != 2 {
			t.Fatalf("after restore: %v, grouped %d", resps[0].Err, dst.grouped.Load())
		}
	})
	t.Run("closed", func(t *testing.T) {
		s := open(t)
		_ = s.Close()
		for _, r := range s.ApplyAll([]*command.Batch{insert("a"), insert("b")}) {
			if r.Err == nil || r.Err.Kind != command.ErrClosed {
				t.Fatalf("got %v", r.Err)
			}
		}
	})
}

func TestStandaloneAndCacheable(t *testing.T) {
	for sql, want := range map[string][2]bool{
		"INSERT INTO t VALUES(1)":                {true, true},
		"  \n\tupdate t set a = 1;  ":            {true, true},
		"DELETE FROM t":                          {true, true},
		"REPLACE INTO t VALUES(1)":               {true, true},
		"INSERT INTO t VALUES(1); DELETE FROM t": {false, false},
		"INSERT INTO t VALUES(';')":              {false, false}, // not certain, so no
		"SELECT 1":                               {false, true},
		"WITH x AS (SELECT 1) SELECT * FROM x":   {false, true},
		"SAVEPOINT a":                            {false, true},
		"PRAGMA query_only = ON":                 {false, false},
		"CREATE TABLE t(id)":                     {false, false},
		"INSERTED":                               {false, false},
		"":                                       {false, false},
	} {
		if got := standalone(sql); got != want[0] {
			t.Errorf("standalone(%q) = %v", sql, got)
		}
		if got := cacheable(sql); got != want[1] {
			t.Errorf("cacheable(%q) = %v", sql, got)
		}
	}
}

func BenchmarkApplyAll(b *testing.B) {
	for _, size := range []int{1, 8, 64} {
		b.Run(fmt.Sprintf("batches=%d", size), func(b *testing.B) {
			s := open(b)
			mustApply(b, s, stmt("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"))
			batches := make([]*command.Batch, size)
			for i := range batches {
				batches[i] = batchOf(stmt("INSERT INTO t(v) VALUES(?)", "value"))
			}
			n := 0
			for b.Loop() {
				for _, r := range s.ApplyAll(batches) {
					if r.Err != nil {
						b.Fatal(r.Err)
					}
				}
				n += size
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(n), "ns/batch")
		})
	}
}

// copyStore replaces the contents of dst with a snapshot of src.
func copyStore(t *testing.T, src, dst *Store) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "snap")
	if err := src.Snapshot(path); err != nil {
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
}
