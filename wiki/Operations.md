# Operations

## Sizing

- Run 3 or 5 voting nodes. More voters make every write wait for more
  acknowledgements without adding much safety.
- Add `WithNonVoter()` replicas for read capacity or for instances that
  come and go.
- Voters should be close to each other on the network. The latency of a
  write is at least one round trip from the leader to the nearest majority.
  Replicas can be anywhere. See
  [Running across regions](Geo-Replication.md).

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
| `cluster-id` | Identity of the cluster the node belongs to |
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
- `node.LeaderContact()` tells how long ago the node last heard from the
  leader. A replica that has been out of contact for long is serving old
  data.
- `db.PingContext` only verifies that the local node is running.

## Rolling restarts and upgrades

Restart one node at a time and wait until it is back (it serves a
linearizable query) before moving on, so a majority is always available.
Restarting the leader causes a short pause in writes while a new leader is
elected; writes issued in that window wait up to `WithApplyTimeout` and then
proceed on the new leader.

Releases can change the protocol spoken between nodes. Nodes with
different protocol versions refuse each other's connections rather than
risk applying writes differently, so such an upgrade cannot be done one
node at a time: stop all nodes, then start them with the new version. Data
directories written by older versions remain readable. The protocol changed
after v0.1.0, after v0.2.1 and after v0.3.0.

## Moving the leader

`node.TransferLeadership(ctx, id)` hands leadership to a chosen voter, or
to the most current one when the ID is empty. Use it before taking the
leader down for maintenance, or to keep the leader near the writers.
Writes pause for a moment and open read-write transactions fail with
`msql.ErrLeadershipLost`.

## Cluster identity

Every cluster has a random identity, created when it is bootstrapped and
reported by `node.ClusterID()`. A node learns it when it joins and keeps
it in its data directory. Nodes with different identities refuse each
other's connections, so two clusters cannot be mixed up by a wrong
address, a copied data directory or a shared secret.

A node that holds data of one cluster and is pointed at another with
`WithJoin` or discovery is refused. It starts as a member of the cluster
its data belongs to and logs an error saying so. If it is meant to join
the other cluster, erase its data directory first.

A cluster created with v0.3.0 or earlier has no identity and behaves as
before; `ClusterID` returns an empty string. It gets one when a node is
recovered with `msql.Recover`.

## Losing the majority

A cluster without a majority of its voters accepts no writes. If the
missing voters will return, wait for them. If they are gone for good,
`msql.Recover` continues the cluster from one surviving node; the
procedure and its cost are described in
[Running across regions](Geo-Replication.md#after-losing-the-voting-region).

## Performance

Run `go test -run xxx -bench . -benchtime 1s .` for figures on your
hardware. What to expect:

- **Local reads** cost about what SQLite costs: a few microseconds for a
  lookup by primary key.
- **Writes are bounded by the disk.** Every write waits until the Raft log
  is synced to disk on a majority of nodes, so a single client writing one
  statement at a time gets roughly one write per sync on one node and half
  that on three. Concurrent writes share a sync: throughput grows almost
  linearly with the number of concurrent clients until the CPU is the
  limit, which is at tens of thousands of writes per second.
- **Without a disk in the way** (`WithInMemory`, or a disk with a fast
  sync) a node applies concurrent writes in under a microsecond each,
  because writes that were committed together share one database
  transaction.
- **Deferred foreign keys make concurrent writes slower to apply.** A
  constraint declared `DEFERRABLE INITIALLY DEFERRED` is checked when a
  transaction ends, so while the schema contains one every write gets a
  transaction of its own, which costs about three times as much.
- **Group statements.** Several statements in one `Exec` or one transaction
  are one log entry and one sync.
- **A linearizable read** costs a round trip from the leader to a majority,
  and one more hop when issued on a follower.
- **A transaction** started on a follower sends every statement to the
  leader. Prefer `ExecBatch`, or single `Exec` calls with several
  statements, where the logic allows it.

## Scaling down

Call `Leave` on instances that are being removed (handle `SIGTERM`
accordingly; see `examples/kvserver`). Remove voters one at a time. Use
`Close` instead for instances that will return with their data directory.

## Clocks

msql does not depend on synchronized clocks for correctness. Timestamps
your application passes as parameters are stored as given.
