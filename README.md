# msql

msql is a Go `database/sql` driver for a SQL database that lives inside your
program and is replicated between all running instances of it with the Raft
consensus algorithm.

Each instance opens a node. The nodes form a cluster, every node keeps a full
copy of the data in a local SQLite database, and a write made through any
node reaches all of them. Nodes can join and leave while the cluster runs.
There is no separate database server to operate.

```go
node, err := msql.Open(
    msql.WithNodeID("a"),
    msql.WithDataDir("/var/lib/myapp"),
    msql.WithBindAddr(":7000"),
    msql.WithBootstrap(),                 // the first instance
    // msql.WithJoin("10.0.0.5:7000"),    // every other instance
)
if err != nil {
    log.Fatal(err)
}
defer node.Close()

db := node.DB() // a regular *sql.DB
_, err = db.Exec("INSERT INTO users(name) VALUES(?)", "ada")
```

## Features

- Standard `database/sql` API: `Exec`, `Query`, prepared statements, named
  parameters, transactions.
- SQLite SQL dialect, pure Go, no CGO.
- Writes accepted on every node and forwarded to the leader automatically.
- Interactive, serializable transactions from any node.
- Local reads by default, linearizable reads on request.
- Dynamic membership: `WithJoin`, `WithDiscovery`, `Node.Leave`,
  `Node.Remove`.
- Schema migrations applied exactly once across the cluster.
- Optional TLS and shared-secret authentication between nodes.
- Configuration through functional options (`msql.With...`).

## Install

```
go get github.com/tpyle/msql
```

## Things to know before you use it

- **Writes must be deterministic.** Every node executes the SQL text of a
  write itself. `random()`, `datetime('now')`, `CURRENT_TIMESTAMP` and
  similar are rejected with `msql.ErrNondeterministic`; compute the value in
  Go and pass it as a parameter.
- **A majority of voting nodes must be up for writes.** Three nodes tolerate
  one failure, five tolerate two. Local reads keep working without a
  majority.
- **One read-write transaction runs at a time, cluster-wide.** Keep
  transactions short.
- **Default reads can be slightly stale** on nodes other than the one that
  wrote. Use `msql.WithConsistency(ctx, msql.ReadLinearizable)` when that
  matters.

The [wiki](wiki/Home.md) covers these in detail.

## Documentation

- [Getting started](wiki/Getting-Started.md)
- [Configuration reference](wiki/Configuration.md)
- [Clustering and membership](wiki/Clustering.md)
- [Transactions and consistency](wiki/Transactions-and-Consistency.md)
- [Running across regions](wiki/Geo-Replication.md)
- [Limitations](wiki/Limitations.md)
- [Operations](wiki/Operations.md)
- [Running in a Kubernetes StatefulSet](wiki/Kubernetes.md) (or use [kmsql](https://github.com/tpyle/kmsql), which does it for you)

Runnable programs are in [examples/](examples):

| Example | Shows |
|---|---|
| `examples/single` | One node, plain `database/sql` usage |
| `examples/cluster` | Three nodes in one process: replication, a transaction, leave, late join |
| `examples/migrations` | Shared schema migrations |
| `examples/geo` | A voting region plus a read replica: bounded staleness, atomic batch, leadership transfer, recovery after losing the voters |
| `examples/kvserver` | A replicated key-value HTTP service, one process per node |
| `examples/crud` | A REST CRUD service deployed as three containers with Docker Compose |

## Development

```
gofmt -l .
go vet ./...
go test -race ./...
CGO_ENABLED=0 go build ./...
```

## License

msql is released under the [MIT License](LICENSE).

Direct dependencies and their licenses:

| Module | License |
|---|---|
| `github.com/hashicorp/raft` | MPL-2.0 |
| `github.com/hashicorp/raft-boltdb/v2` | MPL-2.0 |
| `github.com/hashicorp/go-hclog` | MIT |
| `modernc.org/sqlite` | BSD-3-Clause |
| `golang.org/x/sync` | BSD-3-Clause |

The MPL-2.0 modules are used unmodified. MPL-2.0 applies per file, so it
places no conditions on msql's own source or on programs that import msql,
beyond keeping those modules' source available if you redistribute modified
copies of them.
