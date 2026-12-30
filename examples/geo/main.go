// Command geo demonstrates the features meant for a cluster that spans
// regions: a voting region and a read replica elsewhere, reads that refuse
// to serve outdated data, an atomic batch that needs a single round trip
// to the leader, and recovery on the replica after the voting region is
// lost. Everything runs in one process on loopback; in a real deployment
// each node is its own process in its own location.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"os"
	"time"

	"github.com/tpyle/msql"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func common(id string) []msql.Option {
	return []msql.Option{
		msql.WithNodeID(id),
		msql.WithLogger(quiet),
		// Short timeouts make the demo snappy. Between regions use several
		// times the slowest round trip; see the wiki page on geo-replication.
		msql.WithHeartbeatTimeout(200 * time.Millisecond),
		msql.WithElectionTimeout(200 * time.Millisecond),
	}
}

func open(opts ...msql.Option) *msql.Node {
	node, err := msql.Open(opts...)
	if err != nil {
		log.Fatal(err)
	}
	return node
}

// freeAddr returns a loopback address with a port that is currently free.
// The replica needs a fixed port because it is restarted.
func freeAddr() string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	return ln.Addr().String()
}

func balance(ctx context.Context, db *sql.DB, id int) (int, error) {
	var n int
	err := db.QueryRowContext(ctx, "SELECT balance FROM accounts WHERE id = ?", id).Scan(&n)
	return n, err
}

func main() {
	ctx := context.Background()

	// The voting region: three nodes that decide what is committed.
	voter := func(id string, extra ...msql.Option) *msql.Node {
		return open(append(append(common(id),
			msql.WithInMemory(), msql.WithBindAddr("127.0.0.1:0"), msql.WithSharedSecret("first-secret")), extra...)...)
	}
	east1 := voter("east-1", msql.WithBootstrap())
	east2 := voter("east-2", msql.WithJoin(east1.Addr()))
	east3 := voter("east-3", msql.WithJoin(east1.Addr()))

	// The other region: a replica that receives every write but does not
	// vote, so its distance does not slow writes down. It keeps its data
	// on disk and refuses to answer from data it cannot vouch for.
	dir, err := os.MkdirTemp("", "msql-geo-")
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	west := append(common("west-1"), msql.WithDataDir(dir), msql.WithBindAddr(freeAddr()))
	replica := open(append(west,
		msql.WithSharedSecret("first-secret"),
		msql.WithJoin(east1.Addr()),
		msql.WithNonVoter(),
		msql.WithMaxStaleness(time.Second),
	)...)

	if _, err := east1.DB().ExecContext(ctx,
		"CREATE TABLE accounts(id INTEGER PRIMARY KEY, balance INTEGER NOT NULL CHECK(balance >= 0))"); err != nil {
		log.Fatal(err)
	}

	// A transfer issued far from the leader. As a batch it is one round
	// trip and all or nothing; the CHECK constraint guards the balance.
	if _, err := replica.ExecBatch(ctx,
		msql.Statement{SQL: "INSERT INTO accounts VALUES(1, 100), (2, 0)"},
		msql.Statement{SQL: "UPDATE accounts SET balance = balance - ? WHERE id = 1", Args: []any{30}},
		msql.Statement{SQL: "UPDATE accounts SET balance = balance + ? WHERE id = 2", Args: []any{30}},
	); err != nil {
		log.Fatal(err)
	}
	_, err = replica.ExecBatch(ctx,
		msql.Statement{SQL: "UPDATE accounts SET balance = balance + 500 WHERE id = 2"},
		msql.Statement{SQL: "UPDATE accounts SET balance = balance - 500 WHERE id = 1"},
	)
	fmt.Printf("overdrawing transfer rejected as a whole: %v\n", err != nil)

	// Reads on the replica are local and do not leave the region.
	b, err := balance(ctx, replica.DB(), 2)
	if err != nil {
		log.Fatal(err)
	}
	age, _ := replica.LeaderContact()
	fmt.Printf("replica reads balance %d locally, in contact with the leader (%t)\n", b, age < time.Second)

	// Leadership can be moved to a chosen voter, from any node.
	if err := replica.TransferLeadership(ctx, "east-2"); err != nil {
		log.Fatal(err)
	}
	fmt.Println("leadership handed to east-2")

	// The voting region is lost.
	for _, n := range []*msql.Node{east1, east2, east3} {
		_ = n.Close()
	}
	for {
		_, err = balance(ctx, replica.DB(), 2)
		if errors.Is(err, msql.ErrStale) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	fmt.Println("replica refuses bounded reads: it has lost contact with the leader")
	// The data is still there for callers that accept its age.
	b, err = balance(msql.WithStaleness(ctx, 0), replica.DB(), 2)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("an unbounded read still answers: balance %d\n", b)

	// The region is not coming back: continue on the replica. It is
	// stopped, turned into a cluster of its own, and started as a voter.
	// Recovering gives it a new cluster identity, so nodes of the lost
	// region that come back with their old data cannot reach it.
	oldCluster := replica.ClusterID()
	if err := replica.Close(); err != nil {
		log.Fatal(err)
	}
	if err := msql.Recover(west...); err != nil {
		log.Fatal(err)
	}
	recovered := open(append(west, msql.WithSharedSecret("first-secret"))...)
	defer func() { _ = recovered.Close() }()
	if err := recovered.WaitForLeader(ctx); err != nil {
		log.Fatal(err)
	}
	if _, err := recovered.DB().ExecContext(ctx, "UPDATE accounts SET balance = balance + 1 WHERE id = 2"); err != nil {
		log.Fatal(err)
	}
	b, err = balance(ctx, recovered.DB(), 2)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("recovered node leads (%t) and accepts writes: balance %d\n", recovered.IsLeader(), b)
	fmt.Printf("it is a cluster of its own now: new identity %t\n", recovered.ClusterID() != oldCluster)
}
