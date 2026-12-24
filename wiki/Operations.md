# Operations

## Sizing

- Run 3 or 5 voting nodes. More voters make every write wait for more
  acknowledgements without adding much safety.
- Add `WithNonVoter()` replicas for read capacity or for instances that
  come and go.
- Nodes should be close to each other on the network. The latency of a
  write is at least one round trip from the leader to the nearest majority.

## Security

Traffic between nodes carries all your data and accepts writes, so protect
the cluster port:

- `WithSharedSecret` makes nodes prove to each other that they hold the same
  secret before any data is exchanged. It does not encrypt.
- `WithTLSConfig` encrypts and, with client certificates, authenticates. For
  mutual TLS set `Certificates`, `RootCAs`, `ClientCAs` and
  `ClientAuth: tls.RequireAndVerifyClientCert`. If certificates are not
  issued for the addresses nodes dial, set `ServerName`.
- Use both on networks you do not fully control, and do not expose the port
  publicly.

## Storage

The data directory contains:

| Path | Content |
|---|---|
| `raft/raft.db` | Raft log and metadata (BoltDB) |
| `raft/snapshots/` | The two most recent snapshots |
| `db/` | Local SQLite database, rebuilt on every start |
| `tmp/` | Snapshot staging |

Durability comes from the Raft log; `db/` and `tmp/` are disposable. Disk
usage is roughly the database size times three (database plus two
snapshots) plus the log since the last snapshot.

To back up, copy a consistent view of the data through SQL (for example by
dumping tables inside a read-only transaction) or stop a node and copy its
data directory.

## Logging

msql logs through `log/slog`; pass a logger with `WithLogger`. Routine Raft
messages are emitted at debug level, elections and connection problems at
warn or error. Log lines carry the node ID and, for Raft messages, a
`component` attribute.

## Health

Useful signals to export from your application:

- `node.Leader()` returning an empty address for longer than an election
  takes means the node sees no leader.
- `node.Members()` shows the membership each node believes in; they should
  agree.
- A cheap linearizable query (`SELECT 1` with `ReadLinearizable`) verifies
  that the node can reach a functioning leader.
- `db.PingContext` only verifies that the local node is running.

## Rolling restarts and upgrades

Restart one node at a time and wait until it is back (it serves a
linearizable query) before moving on, so a majority is always available.
Restarting the leader causes a short pause in writes while a new leader is
elected; writes issued in that window wait up to `WithApplyTimeout` and then
proceed on the new leader.

## Scaling down

Call `Leave` on instances that are being removed (handle `SIGTERM`
accordingly; see `examples/kvserver`). Remove voters one at a time. Use
`Close` instead for instances that will return with their data directory.

## Clocks

msql does not depend on synchronized clocks for correctness. Timestamps
your application passes as parameters are stored as given.
