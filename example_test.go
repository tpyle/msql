package msql_test

import (
	"context"
	"fmt"
	"log"
	"log/slog"

	"github.com/tpyle/msql"
)

// Two instances of a program share a table: what one writes, the other
// reads.
func Example() {
	quiet := msql.WithLogger(slog.New(slog.DiscardHandler))
	first, err := msql.Open(
		msql.WithNodeID("first"),
		msql.WithInMemory(),
		msql.WithBindAddr("127.0.0.1:0"),
		msql.WithBootstrap(),
		quiet,
	)
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = first.Close() }()

	second, err := msql.Open(
		msql.WithNodeID("second"),
		msql.WithInMemory(),
		msql.WithBindAddr("127.0.0.1:0"),
		msql.WithJoin(first.Addr()),
		quiet,
	)
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = second.Leave(context.Background()) }()

	if _, err := second.DB().Exec("CREATE TABLE greetings(text TEXT)"); err != nil {
		log.Fatal(err)
	}
	if _, err := second.DB().Exec("INSERT INTO greetings VALUES(?)", "hello from second"); err != nil {
		log.Fatal(err)
	}

	// Ask for a linearizable read so the row is guaranteed to be visible
	// on the other node right away.
	ctx := msql.WithConsistency(context.Background(), msql.ReadLinearizable)
	var text string
	if err := first.DB().QueryRowContext(ctx, "SELECT text FROM greetings").Scan(&text); err != nil {
		log.Fatal(err)
	}
	fmt.Println(text)
	// Output: hello from second
}
