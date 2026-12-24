# Getting started

## Install

```
go get github.com/tpyle/msql
```

msql needs no CGO and no external services.

## A single node

A cluster can consist of one node. It gives you a durable embedded database
and can grow later.

```go
node, err := msql.Open(
    msql.WithNodeID("a"),
    msql.WithDataDir("/var/lib/myapp"),
    msql.WithBindAddr("127.0.0.1:7000"),
    msql.WithBootstrap(),
)
if err != nil {
    log.Fatal(err)
}
defer node.Close()

db := node.DB()
if _, err := db.Exec("CREATE TABLE IF NOT EXISTS notes(id INTEGER PRIMARY KEY, body TEXT)"); err != nil {
    log.Fatal(err)
}
```

`node.DB()` returns a normal `*sql.DB`. The SQL dialect is SQLite's.

## A cluster

Start the first instance with `WithBootstrap` and all others with
`WithJoin`, pointing at any instance that is already running:

```go
// instance 1
msql.Open(msql.WithNodeID("a"), msql.WithDataDir(dir), msql.WithBindAddr("10.0.0.1:7000"),
    msql.WithBootstrap())

// instances 2 and 3
msql.Open(msql.WithNodeID("b"), msql.WithDataDir(dir), msql.WithBindAddr("10.0.0.2:7000"),
    msql.WithJoin("10.0.0.1:7000"))
```

It is safe to keep `WithBootstrap` and `WithJoin` in place across restarts:
a node that finds existing state in its data directory ignores both and
resumes its membership.

Rules of thumb:

- Give every node a unique `WithNodeID` that stays the same across restarts.
- Bootstrap exactly one node of a new cluster.
- Run an odd number of voting nodes: 3 tolerate one failure, 5 tolerate two.

## Schema

Declare the schema as migrations so that every instance can pass the same
list and the cluster applies each one once:

```go
msql.WithMigrations(
    msql.Migration{Version: 1, Name: "create notes", SQL: `CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT)`},
    msql.Migration{Version: 2, Name: "add author",   SQL: `ALTER TABLE notes ADD COLUMN author TEXT`},
)
```

`Open` returns after pending migrations have been applied. Never edit a
migration that has shipped; append a new one.

## Writing data

Writes work on any node:

```go
_, err := db.ExecContext(ctx, "INSERT INTO notes(body, author) VALUES(?, ?)", body, author)
```

Values that differ per node or per moment must be parameters:

```go
// rejected with msql.ErrNondeterministic
db.Exec("INSERT INTO notes(body, created) VALUES(?, datetime('now'))", body)

// correct
db.Exec("INSERT INTO notes(body, created) VALUES(?, ?)", body, time.Now().UTC())
```

## Shutting down

- `node.Close()` stops the node but keeps it a member. Use it when the
  instance will come back with the same data directory.
- `node.Leave(ctx)` removes the node from the cluster first. Use it when the
  instance is going away for good.

## Next

Run the programs in `examples/`, then read
[Transactions and consistency](Transactions-and-Consistency.md) and
[Limitations](Limitations.md).
