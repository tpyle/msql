// Command migrations shows how every instance of a program declares the
// same schema migrations and lets msql apply each of them exactly once
// across the cluster.
package main

import (
	"fmt"
	"io"
	"log"
	"log/slog"

	"github.com/tpyle/msql"
)

// schema is compiled into every instance. Released entries are never
// edited; changes are appended with a higher version.
var schema = []msql.Migration{
	{Version: 1, Name: "create users", SQL: `
		CREATE TABLE users(id INTEGER PRIMARY KEY, email TEXT NOT NULL UNIQUE);
		CREATE INDEX users_email ON users(email);`},
	{Version: 2, Name: "add display name", SQL: `ALTER TABLE users ADD COLUMN display_name TEXT NOT NULL DEFAULT ''`},
	{Version: 3, Name: "seed admin", SQL: `INSERT INTO users(email, display_name) VALUES('admin@example.com', 'Admin')`},
}

func main() {
	quiet := msql.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))

	first, err := msql.Open(
		msql.WithNodeID("first"), msql.WithInMemory(), msql.WithBindAddr("127.0.0.1:0"),
		msql.WithBootstrap(), msql.WithMigrations(schema...), quiet,
	)
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = first.Close() }()

	// The second instance passes the same list; nothing is applied twice.
	second, err := msql.Open(
		msql.WithNodeID("second"), msql.WithInMemory(), msql.WithBindAddr("127.0.0.1:0"),
		msql.WithJoin(first.Addr()), msql.WithMigrations(schema...), quiet,
	)
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = second.Close() }()

	rows, err := second.DB().Query("SELECT version, name FROM " + msql.MigrationsTable + " ORDER BY version")
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var version int
		var name string
		if err := rows.Scan(&version, &name); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("applied migration %d: %s\n", version, name)
	}
	var admins int
	if err := second.DB().QueryRow("SELECT count(*) FROM users").Scan(&admins); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("users: %d\n", admins)
}
