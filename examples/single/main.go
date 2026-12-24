// Command single shows the smallest possible use of msql: one node that
// forms a cluster on its own and is used through database/sql.
package main

import (
	"fmt"
	"log"
	"os"

	"github.com/tpyle/msql"
)

func main() {
	dir, err := os.MkdirTemp("", "msql-single-")
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	node, err := msql.Open(
		msql.WithNodeID("only"),
		msql.WithDataDir(dir),
		msql.WithBindAddr("127.0.0.1:0"),
		msql.WithBootstrap(),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = node.Close() }()

	db := node.DB()
	if _, err := db.Exec("CREATE TABLE IF NOT EXISTS visits(id INTEGER PRIMARY KEY, who TEXT)"); err != nil {
		log.Fatal(err)
	}
	res, err := db.Exec("INSERT INTO visits(who) VALUES(?)", "gopher")
	if err != nil {
		log.Fatal(err)
	}
	id, _ := res.LastInsertId()

	var who string
	if err := db.QueryRow("SELECT who FROM visits WHERE id = ?", id).Scan(&who); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("visit %d by %s\n", id, who)
}
