package store

import (
	"testing"

	"github.com/tpyle/msql/internal/command"
)

func TestCheck(t *testing.T) {
	const ok = command.ErrInternal // sentinel meaning "accepted"
	cases := []struct {
		sql  string
		want command.ErrKind
	}{
		{"INSERT INTO t VALUES(1, 'a')", ok},
		{"", ok},
		{";;", ok},
		{"INSERT INTO t VALUES(random())", command.ErrNondeterministic},
		{"INSERT INTO t VALUES(RANDOM ())", command.ErrNondeterministic},
		{"INSERT INTO t VALUES(randomblob(16))", command.ErrNondeterministic},
		{"INSERT INTO t(random) VALUES(1)", ok},
		{"INSERT INTO t VALUES('random()')", ok},
		{"INSERT INTO t VALUES(1) -- random()", ok},
		{"INSERT INTO t /* random() */ VALUES(1)", ok},
		{"INSERT INTO t VALUES(CURRENT_TIMESTAMP)", command.ErrNondeterministic},
		{"INSERT INTO t VALUES(current_date)", command.ErrNondeterministic},
		{"INSERT INTO t VALUES(current_time)", command.ErrNondeterministic},
		{"INSERT INTO t VALUES('CURRENT_TIMESTAMP')", ok},
		{"CREATE TABLE t(a TEXT DEFAULT CURRENT_TIMESTAMP)", command.ErrNondeterministic},
		{"INSERT INTO t VALUES(datetime('now'))", command.ErrNondeterministic},
		{"INSERT INTO t VALUES(datetime(\"now\"))", command.ErrNondeterministic},
		{"INSERT INTO t VALUES(datetime('NOW', '+1 day'))", command.ErrNondeterministic},
		{"INSERT INTO t VALUES(date(coalesce(NULL, 'now')))", command.ErrNondeterministic},
		{"INSERT INTO t VALUES(datetime())", command.ErrNondeterministic},
		{"INSERT INTO t VALUES(unixepoch())", command.ErrNondeterministic},
		{"INSERT INTO t VALUES(strftime('%s'))", command.ErrNondeterministic},
		{"INSERT INTO t VALUES(strftime('%s', 'now'))", command.ErrNondeterministic},
		{"INSERT INTO t VALUES(strftime('%s', ?))", ok},
		{"INSERT INTO t VALUES(datetime(?))", ok},
		{"INSERT INTO t VALUES(datetime('2026-01-01', '+1 day'))", ok},
		{"INSERT INTO t VALUES('now')", ok},
		{"INSERT INTO date(a, b) VALUES(1, 2)", ok},
		{"UPDATE t SET date = 1", ok},
		{"BEGIN", command.ErrUnsupported},
		{"begin immediate", command.ErrUnsupported},
		{"COMMIT", command.ErrUnsupported},
		{"END", command.ErrUnsupported},
		{"ROLLBACK", command.ErrUnsupported},
		{"INSERT INTO t VALUES(1); COMMIT", command.ErrUnsupported},
		{"SAVEPOINT a; INSERT INTO t VALUES(1); ROLLBACK TO a; RELEASE a", ok},
		{"ATTACH 'x.db' AS x", command.ErrUnsupported},
		{"DETACH x", command.ErrUnsupported},
		{"VACUUM", command.ErrUnsupported},
		{"PRAGMA foreign_keys = OFF", command.ErrUnsupported},
		{"CREATE TEMP TABLE x(a)", command.ErrUnsupported},
		{"CREATE TEMPORARY TABLE x(a)", command.ErrUnsupported},
		{"CREATE TEMP TRIGGER x AFTER INSERT ON t BEGIN DELETE FROM t; END", command.ErrUnsupported},
		{"CREATE TABLE [begin](a); INSERT INTO `commit` VALUES(1)", ok},
		{"CREATE TRIGGER tr AFTER INSERT ON t BEGIN UPDATE t SET a = 1; DELETE FROM u; END; INSERT INTO t VALUES(1)", ok},
		{"CREATE TRIGGER tr AFTER INSERT ON t BEGIN UPDATE t SET a = CASE WHEN a > 1 THEN 2 ELSE 3 END; END", ok},
		{"CREATE TRIGGER tr AFTER INSERT ON t BEGIN UPDATE t SET a = random(); END", command.ErrNondeterministic},
		{"CREATE TRIGGER tr AFTER INSERT ON t BEGIN UPDATE t SET a = 1; END; COMMIT", command.ErrUnsupported},
		{"INSERT INTO t VALUES('it''s', 'unterminated", ok},
		{"INSERT INTO t VALUES(1) /* unterminated", ok},
		{"INSERT INTO [unterminated", ok},
		{"INSERT INTO t VALUES(1.5e3, 0x10)", ok},
	}
	for _, tc := range cases {
		err := Check(tc.sql)
		switch {
		case tc.want == ok && err != nil:
			t.Errorf("%q: unexpected error %v", tc.sql, err)
		case tc.want != ok && err == nil:
			t.Errorf("%q: expected rejection", tc.sql)
		case tc.want != ok && err.Kind != tc.want:
			t.Errorf("%q: got kind %d want %d", tc.sql, err.Kind, tc.want)
		}
	}
}

func FuzzCheck(f *testing.F) {
	f.Add("INSERT INTO t VALUES(datetime('now'))")
	f.Add("CREATE TRIGGER a BEGIN CASE END; END")
	f.Add("'\"`[(,;")
	f.Fuzz(func(t *testing.T, sql string) {
		_ = Check(sql) // must not panic
	})
}

func BenchmarkCheck(b *testing.B) {
	const sql = "INSERT INTO accounts(id, owner, balance, updated) VALUES(?, ?, ?, datetime(?, '+1 day'))"
	for b.Loop() {
		if err := Check(sql); err != nil {
			b.Fatal(err)
		}
	}
}
