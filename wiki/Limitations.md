# Limitations

## Writes must be deterministic

msql replicates the SQL text of a write and each node executes it. The text
must therefore have the same effect everywhere. Writes containing any of the
following are rejected with `msql.ErrNondeterministic`:

- `random()`, `randomblob()`
- `CURRENT_TIME`, `CURRENT_DATE`, `CURRENT_TIMESTAMP` (also as column
  defaults in `CREATE TABLE`)
- `date()`, `time()`, `datetime()`, `julianday()`, `unixepoch()`,
  `strftime()`, `timediff()` when they refer to the current time (`'now'`,
  or no time argument)

Compute such values in Go and pass them as parameters. Reads are not
restricted.

The check looks at the SQL text without fully parsing it. It is deliberately
conservative, so an unusual statement may be rejected although it would be
safe. It does not see through user-defined indirection that SQLite itself
resolves at run time; in particular, do not rely on implicit row order in
writes such as `INSERT ... SELECT` without `ORDER BY` when the order affects
the result (for example through generated row IDs).

## Statements that are not supported in writes

Rejected with `msql.ErrUnsupported`:

- `BEGIN`, `COMMIT`, `END`, `ROLLBACK`: use `database/sql` transactions.
  `SAVEPOINT`, `RELEASE` and `ROLLBACK TO` are allowed.
- `PRAGMA` that changes something. Read-only pragmas such as
  `PRAGMA table_info(t)` work through `Query`.
- `ATTACH`, `DETACH`, `VACUUM`.
- `CREATE TEMP ...`: temporary objects are local to one connection.

Foreign key enforcement is always on and cannot be switched off.

## One writer transaction at a time

A read-write transaction holds a cluster-wide write lock from `Begin` to
`Commit` or `Rollback`. Other writes queue behind it. Throughput for
write-heavy, transaction-heavy workloads is therefore limited; msql targets
applications with modest write rates that need shared, consistent state,
not high-volume OLTP.

All writes go through a single leader, so adding nodes increases read
capacity and fault tolerance, not write capacity. For the same reason a
write is only as fast as the path to the leader: there is no mode in which
several regions accept writes independently. See
[Running across regions](Geo-Replication.md).

## Result sets held in memory

Rows are streamed from the local database for plain local queries. They are
buffered completely in memory for queries inside transactions, linearizable
queries issued on a follower, and writes that return rows (`RETURNING`).
Avoid very large result sets in those cases.

## Startup replays the log

The local SQLite file is rebuilt on every start from the latest snapshot
plus the log entries after it. Startup time grows with the snapshot size and
with `WithSnapshotThreshold`. Taking a snapshot briefly pauses the
application of writes on that node while the database is copied.

## Whole database on every node

Every node stores the complete database. There is no sharding or partial
replication.

## Membership is explicit

- Exactly one node must bootstrap a new cluster; nodes do not elect a
  bootstrapper among themselves.
- Dead nodes are not removed automatically; call `Node.Remove`.
- A cluster that permanently lost its majority does not repair itself.
  `msql.Recover` continues it from one surviving node, at the cost of the
  writes that node had not received; see
  [Running across regions](Geo-Replication.md).

## Outcome of a write can be unknown

If the leader fails at the moment a write is being committed, the client
cannot know whether it took effect and receives `msql.ErrResultUnknown`.
This is inherent to distributed systems; design non-idempotent writes so
they can be verified (for example with a unique request ID column).

## Versions must match

All nodes of a cluster should run the same msql version and the same
SQLite version, since they must execute statements identically. Upgrade
nodes in quick succession rather than running mixed versions for long.
