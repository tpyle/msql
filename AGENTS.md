# msql

A `database/sql` driver for an embedded SQL database (SQLite) replicated
between instances of a program with Raft. Module: `github.com/tpyle/msql`.
License: MIT. Pure Go, must build with `CGO_ENABLED=0`.

## Layout

| Path | Purpose |
|---|---|
| `node.go` | `Open`, `Node` and its membership/status methods. |
| `options.go` | All `With...` options and the private `config` struct. |
| `driver.go` | `database/sql/driver` implementation (connector, conn, stmt, tx, rows, result). |
| `consistency.go` | `ReadConsistency`, `WithConsistency`. |
| `errors.go` | Public sentinel errors, `SQLError`, `convertErr` (internal -> public errors). |
| `migrations.go` | `Migration`, `WithMigrations` logic, `MigrationsTable`. |
| `discovery/` | `Discoverer` interface, `Static`, `DNS`, `Func`. No dependency on the rest. |
| `internal/command/` | Types that cross the Raft log and the wire: `Statement`, `Batch`, `Response`, `Rows`, `Value`, structured `Error` with `ErrKind`. Gob encoded, batch format has a version byte. |
| `internal/store/` | SQLite wrapper (`modernc.org/sqlite`): `Apply` (atomic batch), `Query` (read-only conn), `Session` (interactive write tx), `ReadSession`, `Snapshot`/`Restore`. `check.go` is the lexical determinism / unsupported-statement check. |
| `internal/fsm/` | `raft.FSM` over a `Store` interface; tracks the applied index (`WaitApplied`); snapshot stream = 12 byte header + SQLite file. |
| `internal/transport/` | One TCP listener per node; handshake (mutual HMAC over a shared secret, optional TLS) selects a Raft stream or an RPC stream. Provides the `raft.StreamLayer`. |
| `internal/cluster/` | The engine. `cluster.go` (startup, Raft wiring, close), `exec.go` (leader routing, execute, query), `tx.go` (leader/remote/read-only transactions), `rpc.go` (gob request/reply protocol, connection pool, server loop), `membership.go` (join, leave, remove). |
| `examples/` | `single`, `cluster` (3 nodes in one process), `migrations`, `kvserver` (multi-process HTTP service), `crud` (REST service with `Dockerfile` and `docker-compose.yml`; build context is the repository root, see `.dockerignore`). |
| `wiki/` | User documentation. Keep in sync with behaviour changes. Published to the GitHub wiki by `.github/workflows/wiki.yaml`, so link between pages as `Page.md` and to anything outside `wiki/` with a full URL. |
| `.github/` | `workflows/auto.yaml` (tidy, gofmt, vet, CGO-free build, race tests, golangci-lint; job name `Test and Lint`), `workflows/wiki.yaml`, `dependabot.yml`, `CODEOWNERS`. |

## Design facts worth knowing

- Replication is statement based. Every node executes the SQL of a write, so
  writes must be deterministic; `store.Check` rejects the obvious offenders.
  `leaderExecute` and `leaderTx` are the only places that call it.
- The SQLite file is a cache: `store.Open` deletes any existing database and
  Raft rebuilds it from snapshot + log on start. This is what makes replay
  safe; do not persist the database across restarts without also persisting
  the applied index atomically with it.
- `Cluster.writeLock` is a weighted semaphore: plain writes take weight 1,
  an interactive transaction takes the full weight. It only matters on the
  leader.
- Interactive transaction (`leaderTx`): holds the write lock and a real
  SQLite transaction on the single write connection, records successful
  write statements, and on commit rolls the local transaction back and
  proposes the recorded statements as one Raft entry. FSM `Apply` shares the
  single write connection, so it blocks while a session is open; leadership
  loss, the transaction timeout and connection loss all abort the session.
- `store.Session.afterError` probes with `BEGIN` after a failed statement to
  detect SQLite having rolled back the whole transaction (e.g. `INSERT OR
  ROLLBACK`). Without it later statements would run in autocommit mode and
  bypass Raft.
- A restarted node waits in `Cluster.waitReplayed` (bounded, 10s) until its
  on-disk log has been re-applied, because committed entries are only
  applied after contact with a leader.
- Orchestrator integration (for example choosing `Leave` or `Close` on
  shutdown in Kubernetes) deliberately lives outside this module;
  `wiki/Kubernetes.md` lists what such a layer must do.
- Query classification: there is no parser. A query runs on a
  `query_only` connection first; a read-only error (SQLite code 8) means it
  is a write and it is re-routed through Raft.
- Read-your-writes: replies carry the Raft index and the calling node waits
  for its own FSM to reach it (`waitLocal`).
- `ErrResultUnknown` is returned only when a write may have reached the
  leader. Idle pooled connections are watched (`peerConn.watchIdle`) so a
  connection closed by a dead leader is not reused for a write.
- Internal errors are `*command.Error`; only the root package converts them
  to public errors (`convertErr`).

## Conventions

- Options use the functional `With...` pattern; add new settings there and
  thread them through `cluster.Config`.
- Public API follows semantic versioning (currently v0).
- No emojis; ASCII in logs and code.
- Doc comments describe current behaviour, not history.
- Never run `git commit` / `git merge` / `git rebase`: commits are signed
  with a hardware key by the human. Stage changes and print the command.

## Checks

```
gofmt -l .
go vet ./...
go run honnef.co/go/tools/cmd/staticcheck@latest ./...
go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0 run ./...
go test -race ./...
CGO_ENABLED=0 go build ./...
```

CI runs golangci-lint with its default linters, which include errcheck:
an ignored error must be explicit (`_ = x.Close()`,
`defer func() { _ = x.Close() }()`). Keep the version in
`.github/workflows/auto.yaml` and the command above the same.

The `staticcheck` and `golangci-lint` binaries installed on the development
machine were built with an older Go and cannot analyse this module; use
`go run ...@latest` as above.

Integration tests start real nodes on loopback with 150ms Raft timeouts and
take about 30 seconds in total under the race detector. Tests that restart a
node need a fixed port (`freeAddr` / `freePort` helpers) because the Raft
address must stay the same.
