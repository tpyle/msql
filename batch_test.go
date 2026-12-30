package msql

import (
	"database/sql"
	"errors"
	"testing"
	"time"
)

func TestNamedValues(t *testing.T) {
	when := time.Unix(100, 0).UTC()
	s := "text"
	got, err := namedValues([]any{1, int8(2), "a", nil, 1.5, true, []byte("b"), when, &s, sql.Named("n", uint16(7)), sql.NullString{}})
	if err != nil {
		t.Fatal(err)
	}
	want := []any{int64(1), int64(2), "a", nil, 1.5, true, []byte("b"), when, "text", int64(7), nil}
	if len(got) != len(want) {
		t.Fatalf("got %d values", len(got))
	}
	for i, w := range want {
		if b, ok := w.([]byte); ok {
			if string(got[i].Value.([]byte)) != string(b) {
				t.Errorf("value %d: got %v", i, got[i].Value)
			}
		} else if got[i].Value != w {
			t.Errorf("value %d: got %#v, want %#v", i, got[i].Value, w)
		}
		if got[i].Ordinal != i+1 {
			t.Errorf("value %d: ordinal %d", i, got[i].Ordinal)
		}
	}
	if got[9].Name != "n" {
		t.Errorf("name: got %q", got[9].Name)
	}
	if _, err := namedValues([]any{struct{}{}}); err == nil {
		t.Fatal("an unsupported type must be rejected")
	}
	if got, err := namedValues(nil); err != nil || len(got) != 0 {
		t.Fatalf("got %v, %v", got, err)
	}
}

func TestExecBatch(t *testing.T) {
	nodes := openCluster(t, 3)
	ctx := testCtx(t)
	if _, err := nodes[0].DB().ExecContext(ctx,
		"CREATE TABLE accounts(id INTEGER PRIMARY KEY, balance INTEGER NOT NULL CHECK(balance >= 0))"); err != nil {
		t.Fatal(err)
	}
	balances := func(n *Node) (a, b int) {
		t.Helper()
		lin := WithConsistency(ctx, ReadLinearizable)
		if err := n.DB().QueryRowContext(lin, "SELECT coalesce(sum(balance),0) FROM accounts WHERE id = 1").Scan(&a); err != nil {
			t.Fatal(err)
		}
		if err := n.DB().QueryRowContext(lin, "SELECT coalesce(sum(balance),0) FROM accounts WHERE id = 2").Scan(&b); err != nil {
			t.Fatal(err)
		}
		return a, b
	}
	for _, n := range []*Node{nodes[0], follower(t, nodes)} {
		name := "follower"
		if n.IsLeader() {
			name = "leader"
		}
		t.Run(name, func(t *testing.T) {
			if _, err := n.DB().ExecContext(ctx, "DELETE FROM accounts"); err != nil {
				t.Fatal(err)
			}
			res, err := n.ExecBatch(ctx,
				Statement{SQL: "INSERT INTO accounts VALUES(?, ?)", Args: []any{1, 100}},
				Statement{SQL: "INSERT INTO accounts VALUES(:id, :balance)", Args: []any{sql.Named("id", 2), sql.Named("balance", 0)}},
				Statement{SQL: "UPDATE accounts SET balance = balance + 1"},
			)
			if err != nil {
				t.Fatal(err)
			}
			if len(res) != 3 {
				t.Fatalf("got %d results", len(res))
			}
			if id, _ := res[1].LastInsertId(); id != 2 {
				t.Errorf("last insert id: got %d", id)
			}
			if rows, _ := res[2].RowsAffected(); rows != 2 {
				t.Errorf("rows affected: got %d", rows)
			}
			// The second statement violates the CHECK constraint, so the
			// first must not survive either.
			_, err = n.ExecBatch(ctx,
				Statement{SQL: "UPDATE accounts SET balance = balance + 500 WHERE id = 2"},
				Statement{SQL: "UPDATE accounts SET balance = balance - 500 WHERE id = 1"},
			)
			var sqlErr *SQLError
			if !errors.As(err, &sqlErr) || sqlErr.Code&0xff != CodeConstraint {
				t.Fatalf("got %v", err)
			}
			if a, b := balances(n); a != 101 || b != 1 {
				t.Fatalf("a failed batch must change nothing, got %d and %d", a, b)
			}
			if _, err := n.ExecBatch(ctx,
				Statement{SQL: "UPDATE accounts SET balance = balance + 50 WHERE id = 2"},
				Statement{SQL: "UPDATE accounts SET balance = balance - 50 WHERE id = 1"},
			); err != nil {
				t.Fatal(err)
			}
			if a, b := balances(n); a != 51 || b != 51 {
				t.Fatalf("got %d and %d", a, b)
			}
		})
	}
	n := nodes[0]
	if _, err := n.ExecBatch(ctx); err == nil {
		t.Fatal("an empty batch must be rejected")
	}
	if _, err := n.ExecBatch(ctx, Statement{SQL: "UPDATE accounts SET balance = random()"}); !errors.Is(err, ErrNondeterministic) {
		t.Fatalf("got %v", err)
	}
	if _, err := n.ExecBatch(ctx, Statement{SQL: "UPDATE accounts SET balance = ?", Args: []any{struct{}{}}}); err == nil {
		t.Fatal("an unsupported argument must be rejected")
	}
	if _, err := n.ExecBatch(ctx, Statement{SQL: "BEGIN"}); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("got %v", err)
	}
}
