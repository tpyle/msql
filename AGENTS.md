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
| `consistency.go` | `ReadConsistency`, `WithConsistency`, `WithStaleness`. |
| `batch.go` | `Statement`, `Node.ExecBatch` (atomic multi-statement write in one round trip). |
| `recover.go` | `Recover`: offline rewrite of a node into a one-member cluster. |
| `errors.go` | Public sentinel errors, `SQLError`, `convertErr` (internal -> public errors). |
| `migrations.go` | `Migration`, `WithMigrations` logic, `MigrationsTable`. |
| `discovery/` | `Discoverer` interface, `Static`, `DNS`, `Func`. No dependency on the rest. |
| `internal/command/` | Types that cross the Raft log and the wire: `Statement`, `Batch`, `Response`, `Rows`, `Value`, structured `Error` with `ErrKind`. Gob encoded, batch format has a version byte. |
| `internal/store/` | SQLite wrapper (`modernc.org/sqlite`): `Apply` (atomic batch), `Query` (read-only conn), `Session` (interactive write tx), `ReadSession`, `Snapshot`/`Restore`. `conn.go` is a raw driver connection with a prepared statement cache, and the single write connection (`writer`). `pool.go` is the read connection pool and streaming `Rows`. `check.go` is the lexical determinism / unsupported-statement check. |
| `internal/fsm/` | `raft.FSM` and `raft.BatchingFSM` over a `Store` interface; tracks the applied index (`WaitApplied`); snapshot stream = 12 byte header + SQLite file. |
| `internal/transport/` | One TCP listener per node; handshake (mutual HMAC over a shared secret, optional TLS) selects a Raft stream or an RPC stream. Provides the `raft.StreamLayer`. |
| `internal/cluster/` | The engine. `cluster.go` (startup, Raft wiring, close), `exec.go` (leader routing, execute, query), `tx.go` (leader/remote/read-only transactions), `rpc.go` (gob request/reply protocol, connection pool, server loop), `membership.go` (join, leave, remove, leadership transfer), `recover.go` (offline `raft.RecoverCluster`). |
| `examples/` | `single`, `cluster` (3 nodes in one process), `geo` (voters plus a replica: staleness bound, batch, transfer, recovery), `migrations`, `kvserver` (multi-process HTTP service), `crud` (REST service with `Dockerfile` and `docker-compose.yml`; build context is the repository root, see `.dockerignore`). |
| `wiki/` | User documentation. Keep in sync with behaviour changes. Published to the GitHub wiki by `.github/workflows/wiki.yaml`, so link between pages as `Page.md` and to anything outside `wiki/` with a full URL. |
| `.github/` | `workflows/auto.yaml` (tidy, gofmt, vet, CGO-free build, race tests, one iteration of every benchmark, golangci-lint; job name `Test and Lint`), `workflows/wiki.yaml`, `dependabot.yml`, `CODEOWNERS`. |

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
- Read-your-writes: replies carry the Raft index and the calling node
  records it (`noteWrite`). Writes do not wait for the local FSM, because a
  follower only learns of a commit from the leader's next message, up to
  ~100ms later when no other write follows. Instead, while the node is
  behind its own write, queries are served by the leader (`freshRead`) and
  local read-only transactions wait (`awaitWrites`). Anything that reads
  the local database on behalf of a caller must go through one of the two.
- Log entries use a hand written binary encoding (`command.EncodeBatch`,
  version byte 2); the gob format of v0.1.0 (version byte 1) is still
  decoded. Result sets implement `encoding.BinaryMarshaler`, which gob
  picks up inside RPC messages. Both decoders are fuzzed; gob for log
  entries cost about 20us per entry because every new decoder recompiles
  its type information.
- Changing anything nodes exchange requires bumping
  `transport.protocolVersion`, so mixed versions refuse to connect instead
  of diverging.
- `store.Apply` runs a batch of one plain INSERT/UPDATE/DELETE/REPLACE
  without BEGIN/COMMIT (`standalone`). The test is deliberately narrow:
  SAVEPOINT or a multi-statement string outside a transaction would leave
  the write connection in a transaction or lose atomicity.
- The database is opened with SQLite's `unix-excl` VFS on unix: the node is
  the only process using the file, and this removes the locking system
  calls from every transaction.
- Neither reads nor writes go through an inner `database/sql`: the store
  holds raw SQLite driver connections (`store.conn`). Only snapshots
  (`handles.aux`) use `database/sql`.
- Every `store.conn` keeps statements prepared (`conn.prepared`, LRU).
  Compiling costs SQLite about as much as running a small statement.
  Only statements that read or modify data or control a transaction are
  kept (`cacheable`): some PRAGMAs take effect when compiled, not when run.
  The driver panics when a connection is used after `Close`; `conn.closed`
  guards against that.
- `store.Rows` passes `driver.RowsColumnScanner` (Go 1.27) through
  `cluster.ColumnScanner` to the root driver's `scanRows`, so a column of
  a local read goes from SQLite straight into the destination given to
  `Scan`. Rows that arrive from another node are buffered and use the
  plain `rows` type. `TestDirectScanMatchesBuffered` keeps the two paths
  producing identical values.
- The files of a replaced or closed database are deleted only after its
  last read connection is gone (`connPool.drained`). A connection opens
  the write-ahead log on its first query, and SQLite then looks the
  database file up by name; deleting it earlier made that query fail with
  a disk I/O error (1802). A reader that finds the pool of a replaced
  database closed takes a connection from the new one (`Store.readConn`).
  The race shows on ext4 (CI) and almost never on tmpfs or overlayfs.
  Because the deletion can happen after `Close` returned, every store
  uses file names with a random part (`Store.id`): a node reopened in the
  same directory must not lose its files to the store it replaced.
- The read pool keeps one idle connection per CPU. With `database/sql`'s
  default of two, parallel readers opened and closed SQLite connections
  constantly, which cost several times more than the queries themselves.
- Raft hands the FSM all entries that were committed together
  (`FSM.ApplyBatch`), and `Store.ApplyAll` runs consecutive entries of
  plain INSERT/UPDATE/DELETE/REPLACE statements in one SQLite transaction
  (`applyGroup`); a transaction per entry costs about three times as
  much. Which entries share a transaction depends on timing and differs
  between nodes, so the outcome of an entry must never depend on it.
  `applyGroup` gives up, and the entries are applied one by one, when a
  statement ended the whole transaction (`ON CONFLICT ROLLBACK`,
  `RAISE(ROLLBACK)`) or COMMIT failed, and it is not used at all while the
  schema mentions a deferred foreign key (`writer.groupSafe`), which is
  checked at COMMIT and could be satisfied by a later entry. Anything
  that is not plain DML is applied alone and makes the store look at the
  schema again. `TestApplyAllMatchesApply` (random batches, random
  grouping) and `TestNodesStayIdenticalUnderConflicts` guard this; both
  were checked to fail when one of the rules is removed. Any new way for
  a statement to depend on its transaction must be added to all three
  places.
- SQLite's `last_insert_rowid()` and `changes()` belong to the connection,
  not to the data: they differ between nodes after a restart, and a
  given-up group runs earlier entries twice. Inside one entry they are
  reliable. `LastInsertId` and `RowsAffected` of a statement that did not
  insert or modify rows are whatever the connection last saw.
- `leaderTx` begins with `leaderReadCheck` (a barrier once per term plus
  `VerifyLeader`) instead of a barrier per transaction.
- Benchmarks live in `bench_test.go`. Disk benchmarks must not use
  `testOpts`, which sets `WithInMemory`.
- `ErrResultUnknown` is returned only when a write may have reached the
  leader. Idle pooled connections are watched (`peerConn.watchIdle`) so a
  connection closed by a dead leader is not reused for a write.
- Geo scope: the library supports one leader with voters close together
  and non-voting replicas elsewhere (`wiki/Geo-Replication.md`). Local
  writes in every region (per-region Raft groups) and multi-writer
  replication deliberately live outside this module. Choosing where the
  leader runs is also left to the caller; `TransferLeadership` is only the
  primitive, because the Raft configuration carries no per-node metadata
  to base a placement policy on.
- The staleness bound (`WithMaxStaleness`, `Cluster.stale`) compares
  against `raft.LastContact`, so it bounds contact with the leader, not
  apply lag. A stale query asks the leader it knows, and the one that
  node names if leadership just moved (`staleReadFrom`), but never waits
  in `forLeader`; the request is dropped as soon as Raft stops naming that
  node as leader (`askWhileLeader`), so a cut-off replica fails fast.
  Without a known leader the statement is started locally only to learn
  whether it writes (`staleWithoutLeader`): writes are not subject to the
  bound and take the normal write path. A stale read-only transaction fails instead of moving to
  the leader, where it would take the write lock.
- `Recover` is a function, not an `Open` option, so that it cannot be left
  in a deployment's configuration and run on every start. It needs the
  node's future address without listening (`transport.AdvertiseFor`) and
  opens the Raft log with a lock timeout so a running node is detected.
  It gives the node a new cluster identity.
- Cluster identity (`internal/cluster/identity.go`,
  `transport.ClusterID`): a random ID minted at bootstrap and by
  `Recover`, kept in `<DataDir>/cluster-id` and sent, authenticated, in
  every handshake. Different IDs never connect. When only one end has an
  ID, requests are allowed and replication is refused
  (`transport.compatible`). A node without Raft state asks for the ID
  (`opIdentify`, answered by every node) before it joins, so it has it
  before the leader replicates to it; a node with state never takes one
  over, and `opJoin` is refused unless the IDs are equal. Without this
  the former members of a recovered cluster, which still list the
  recovered node at its address, drew it back in and both sides ended up
  with each other's writes (`TestRecoveredNodeIgnoresFormerMembers`).
  Clusters from before v0.4.0 have no ID until recovered; the rules above
  are what protects a node recovered from such a cluster.
- Values of `command.ErrKind` cross the wire: append new kinds at the
  end.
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
take about 30 seconds in total under the race detector. The development
machine has no C headers, so `-race` (which needs cgo) only works in a
container (`golang` image, repository mounted); everything else runs
natively with `CGO_ENABLED=0`. Tests that restart a
node need a fixed port (`freeAddr` / `freePort` helpers) because the Raft
address must stay the same.
