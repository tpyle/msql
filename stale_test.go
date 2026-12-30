package msql

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"
)

func TestStalenessFromContext(t *testing.T) {
	ctx := context.Background()
	if got := stalenessFrom(ctx, time.Second); got != time.Second {
		t.Fatalf("fallback: got %s", got)
	}
	if got := stalenessFrom(WithStaleness(ctx, time.Minute), time.Second); got != time.Minute {
		t.Fatalf("override: got %s", got)
	}
	if got := stalenessFrom(WithStaleness(ctx, 0), time.Second); got != 0 {
		t.Fatalf("an explicit zero removes the bound, got %s", got)
	}
}

// TestMaxStaleness drives the bound through database/sql: the node default,
// the per call override, and the error once the leader is gone.
func TestMaxStaleness(t *testing.T) {
	first := open(t, testOpts("n0", WithBootstrap())...)
	if err := first.WaitForLeader(testCtx(t)); err != nil {
		t.Fatal(err)
	}
	replica := open(t, testOpts("replica", WithJoin(first.Addr()), WithNonVoter(),
		WithMaxStaleness(300*time.Millisecond))...)
	ctx := testCtx(t)
	if _, err := first.DB().ExecContext(ctx, "CREATE TABLE t(id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := replica.DB().QueryRowContext(ctx, "SELECT count(*) FROM t").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if age, ok := replica.LeaderContact(); !ok || age > time.Second {
		t.Fatalf("contact: %s, %v", age, ok)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(20 * time.Second)
	var err error
	for time.Now().Before(deadline) {
		if err = replica.DB().QueryRowContext(ctx, "SELECT count(*) FROM t").Scan(&n); errors.Is(err, ErrStale) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !errors.Is(err, ErrStale) {
		t.Fatalf("got %v", err)
	}
	// Give the replica time to notice that the leader is gone, after which
	// a read-only transaction is refused as well.
	for time.Now().Before(deadline) {
		if _, addr := replica.Leader(); addr == "" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, err := replica.DB().BeginTx(ctx, &sql.TxOptions{ReadOnly: true}); !errors.Is(err, ErrStale) {
		t.Fatalf("got %v", err)
	}
	unbounded := WithStaleness(ctx, 0)
	if err := replica.DB().QueryRowContext(unbounded, "SELECT count(*) FROM t").Scan(&n); err != nil {
		t.Fatalf("an unbounded read must still work: %v", err)
	}
	tx, err := replica.DB().BeginTx(unbounded, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	_ = tx.Rollback()
	if err := replica.DB().PingContext(ctx); err != nil {
		t.Fatalf("ping does not depend on the bound: %v", err)
	}
}
