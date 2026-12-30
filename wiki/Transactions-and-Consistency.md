# Transactions and consistency

## Writes

`Exec` (and any statement that modifies data, including `INSERT ...
RETURNING` issued through `Query`) is replicated. The call returns after

1. a majority of voters has stored the write, and
2. the leader has applied it.

A node always reads its own writes, even with local reads. A follower
applies a write slightly after the leader has acknowledged it, so until it
has caught up with a write made through it, its queries are answered by
the leader and its read-only transactions wait. Neither is visible to the
program except as a slightly slower read.

There is one exception. If the leader fails right after acknowledging a
write and no new leader can be elected, the node that issued the write
cannot learn that it was committed. Its first read waits for
`WithApplyTimeout`; reads after that are served from the local database
without the write, until a leader is back.

Several statements in one `Exec`, separated by semicolons, are applied
atomically. `Node.ExecBatch` does the same for statements that each have
their own arguments and returns a result per statement:

```go
results, err := node.ExecBatch(ctx,
    msql.Statement{SQL: "INSERT INTO orders(id, item) VALUES(?, ?)", Args: []any{id, item}},
    msql.Statement{SQL: "UPDATE stock SET left = left - 1 WHERE item = ?", Args: []any{item}},
)
```

Either all statements take effect or none. Unlike a transaction, a batch
is sent to the leader in one piece, so it does not hold up other writers
while statements travel back and forth.

## Reads

| Level | Served by | Sees | Needs a leader |
|---|---|---|---|
| `ReadLocal` (default) | the node itself | everything this node wrote, and other nodes' writes after a short replication delay | no |
| `ReadLinearizable` | the leader | every write acknowledged before the read started | yes |

Choose per node with `WithReadConsistency` or per call:

```go
ctx := msql.WithConsistency(ctx, msql.ReadLinearizable)
db.QueryRowContext(ctx, "SELECT balance FROM accounts WHERE id = ?", id)
```

`ReadLocal` can be given a limit with `WithMaxStaleness` (per node) or
`msql.WithStaleness(ctx, d)` (per call): a node that has been out of
contact with the leader for longer passes queries to the leader, or fails
them with `msql.ErrStale` when it knows of none. Without a limit a node
that is cut off keeps answering from the data it has. Details are in
[Running across regions](Geo-Replication.md).

Use linearizable reads when one node must observe what another node just
wrote, for example a request that is load-balanced to a different instance
than the one that handled the preceding write.

## Transactions

```go
tx, err := db.BeginTx(ctx, nil)
// ...
var balance int
tx.QueryRowContext(ctx, "SELECT balance FROM accounts WHERE id = ?", from).Scan(&balance)
tx.ExecContext(ctx, "UPDATE accounts SET balance = ? WHERE id = ?", balance-amount, from)
tx.ExecContext(ctx, "UPDATE accounts SET balance = balance + ? WHERE id = ?", amount, to)
err = tx.Commit()
```

Read-write transactions:

- run on the leader, from whichever node they were started;
- see their own uncommitted changes, and return real `LastInsertId` and
  `RowsAffected` values;
- are invisible to everyone else until `Commit`, which replicates all their
  writes as one atomic unit;
- are **serializable**: only one runs in the cluster at a time, and other
  writes wait for it. Every `sql.IsolationLevel` is accepted and gets this
  behaviour.

Because a transaction blocks all other writers, keep it short and never
wait for user input or slow external calls inside one. A transaction open
longer than `WithTxTimeout` (30 seconds by default) is rolled back and its
operations fail with `msql.ErrTxTimeout`.

A statement that fails inside a transaction (for example a constraint
violation) does not end it; you may continue or roll back. Constraints
declared `DEFERRABLE INITIALLY DEFERRED` are checked at `Commit`.

### Read-only transactions

```go
tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
```

Under `ReadLocal` this reads a stable snapshot of the local database, does
not involve the leader and blocks nobody. Under `ReadLinearizable` it runs
on the leader like a read-write transaction. With a staleness limit in
effect it fails with `msql.ErrStale` instead of reading data that is too
old.

## Errors to handle

| Error | Meaning | What to do |
|---|---|---|
| `*msql.SQLError` | The SQL engine rejected the statement. `Code & 0xff` is the SQLite result code (`msql.CodeConstraint` for constraint violations). | Fix the statement or handle the conflict. |
| `msql.ErrNoLeader` | No leader for the whole timeout. Nothing was written. | Retry later; check that a majority is up. |
| `msql.ErrLeadershipLost` | The transaction was rolled back because the leader changed. Nothing was written. | Retry the whole transaction. |
| `msql.ErrResultUnknown` | The leader was lost while a write or commit was in flight. It may or may not have been applied. | Read back to check, or retry if the write is idempotent. |
| `msql.ErrTxTimeout` | The transaction exceeded `WithTxTimeout`. | Make it shorter; retry. |
| `msql.ErrTimeout` | Waiting for a running transaction or the leader took too long. | Retry. |
| `msql.ErrStale` | The node has been out of contact with the leader for longer than the staleness limit. | Fail the request, or read again without a limit and treat the result as possibly outdated. |
| `msql.ErrNondeterministic` | A write used `random()`, the current time or similar. | Pass the value as a parameter. |
| `msql.ErrUnsupported` | The statement cannot be replicated (`BEGIN`, `PRAGMA`, `ATTACH`, `VACUUM`, temporary tables). | See [Limitations](Limitations.md). |
| `msql.ErrClosed` | The node was shut down. | |

All of them work with `errors.Is` / `errors.As`.

A retry helper for transactions typically retries on `ErrLeadershipLost`,
`ErrNoLeader` and `ErrTimeout`, and treats `ErrResultUnknown` according to
whether the transaction is safe to repeat.
