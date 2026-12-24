// Command cluster runs three msql nodes inside one process to demonstrate
// replication, transactions, a node leaving and a node joining later. In a
// real deployment each node lives in its own process; see the kvserver
// example for that.
package main

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log"
	"log/slog"
	"time"

	"github.com/tpyle/msql"
)

func start(id string, extra ...msql.Option) *msql.Node {
	opts := append([]msql.Option{
		msql.WithNodeID(id),
		msql.WithInMemory(),
		msql.WithBindAddr("127.0.0.1:0"),
		msql.WithSharedSecret("example-secret"),
		msql.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
		// Short timeouts make the demo snappy; keep the defaults in production.
		msql.WithHeartbeatTimeout(200 * time.Millisecond),
		msql.WithElectionTimeout(200 * time.Millisecond),
	}, extra...)
	node, err := msql.Open(opts...)
	if err != nil {
		log.Fatalf("start %s: %v", id, err)
	}
	return node
}

func count(db *sql.DB) int {
	// A linearizable read is guaranteed to see every acknowledged write.
	ctx := msql.WithConsistency(context.Background(), msql.ReadLinearizable)
	var n int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM events").Scan(&n); err != nil {
		log.Fatal(err)
	}
	return n
}

func main() {
	ctx := context.Background()

	a := start("a", msql.WithBootstrap())
	defer func() { _ = a.Close() }()
	b := start("b", msql.WithJoin(a.Addr()))
	defer func() { _ = b.Close() }()
	c := start("c", msql.WithJoin(a.Addr()))

	// Any node accepts writes; they are forwarded to the leader.
	if _, err := c.DB().Exec("CREATE TABLE events(id INTEGER PRIMARY KEY, node TEXT, what TEXT)"); err != nil {
		log.Fatal(err)
	}
	for _, n := range []*msql.Node{a, b, c} {
		if _, err := n.DB().Exec("INSERT INTO events(node, what) VALUES(?, ?)", n.ID(), "hello"); err != nil {
			log.Fatal(err)
		}
	}
	for _, n := range []*msql.Node{a, b, c} {
		fmt.Printf("node %s sees %d events\n", n.ID(), count(n.DB()))
	}

	// A transaction started on any node is atomic across the cluster.
	tx, err := b.DB().BeginTx(ctx, nil)
	if err != nil {
		log.Fatal(err)
	}
	var seen int
	if err := tx.QueryRow("SELECT count(*) FROM events").Scan(&seen); err != nil {
		log.Fatal(err)
	}
	if _, err := tx.Exec("INSERT INTO events(node, what) VALUES(?, ?)", b.ID(), fmt.Sprintf("saw %d events", seen)); err != nil {
		log.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		log.Fatal(err)
	}

	// Node c goes away for good.
	if err := c.Leave(ctx); err != nil {
		log.Fatal(err)
	}
	members, err := a.Members()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("after c left: %d members\n", len(members))

	// A new node joins later and receives all existing data.
	d := start("d", msql.WithJoin(a.Addr(), b.Addr()))
	defer func() { _ = d.Leave(ctx) }()
	fmt.Printf("late joiner d sees %d events\n", count(d.DB()))
}
