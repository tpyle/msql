# Configuration

A node is configured with options passed to `msql.Open`.

## Identity and storage

| Option | Default | Meaning |
|---|---|---|
| `WithNodeID(id)` | host name | Unique, permanent ID of the node. |
| `WithDataDir(dir)` | none (required) | Directory for the Raft log, snapshots and the local database. |
| `WithInMemory()` | off | Keep Raft state in memory; the node forgets everything, including its membership, when it stops. Replaces `WithDataDir`. Intended for tests. |

## Network

| Option | Default | Meaning |
|---|---|---|
| `WithBindAddr(addr)` | `:7000` | Listen address for traffic from other nodes. Port `0` picks a free port. |
| `WithAdvertiseAddr(addr)` | derived | Address other nodes dial. Defaults to the bind address; when bound to all interfaces, the first non-loopback IPv4 address of the host. Set it behind NAT or when the default guess is wrong. |
| `WithTLSConfig(cfg)` | off | TLS for all traffic between nodes. One `*tls.Config` serves both accepting and dialing. |
| `WithSharedSecret(s)` | empty | Secret all nodes must share; connections from nodes without it are refused. Authenticates, does not encrypt. |

## Forming a cluster

| Option | Meaning |
|---|---|
| `WithBootstrap()` | Create a new single node cluster if the node has no state. |
| `WithJoin(addrs...)` | Addresses of existing members to join through. |
| `WithDiscovery(d)` | A `discovery.Discoverer` supplying member addresses, e.g. `discovery.DNS("svc.ns.svc.cluster.local", 7000)`. |
| `WithNonVoter()` | Join as a read replica that does not vote. |
| `WithJoinTimeout(d)` | How long `Open` keeps trying to join and migrate. Default one minute. |

All three of bootstrap, join and discovery are ignored when the data
directory already holds state.

## Behaviour

| Option | Default | Meaning |
|---|---|---|
| `WithReadConsistency(level)` | `ReadLocal` | Default consistency of queries. |
| `WithMaxStaleness(d)` | none | Longest time a node may be out of contact with the leader and still answer `ReadLocal` reads from its own data. See [Running across regions](Geo-Replication.md). |
| `WithApplyTimeout(d)` | 10s | Limit for a single write, including waiting for a leader, when the context has no deadline. |
| `WithTxTimeout(d)` | 30s | Maximum lifetime of a read-write transaction. Use the same value on all nodes. |
| `WithMigrations(m...)` | none | Schema migrations applied by `Open`. |
| `WithLogger(l)` | `slog.Default()` | Destination for logs. |

## Raft tuning

| Option | Default | Meaning |
|---|---|---|
| `WithHeartbeatTimeout(d)` | 1s | Time without leader contact before a follower starts an election. |
| `WithElectionTimeout(d)` | 1s | Time a candidate waits for votes. Not lower than the heartbeat timeout. |
| `WithSnapshotInterval(d)` | 2m | How often to check whether a snapshot is due. |
| `WithSnapshotThreshold(n)` | 8192 | Log entries after which a snapshot is taken. |

Use the same timeouts on all nodes. Lower heartbeat and election timeouts
shorten failover but make spurious elections more likely on slow networks.
For clusters whose voters are far apart see
[Running across regions](Geo-Replication.md).

## Per-call settings

```go
ctx = msql.WithConsistency(ctx, msql.ReadLinearizable)
rows, err := db.QueryContext(ctx, "SELECT ...")
```

`msql.WithStaleness(ctx, d)` overrides `WithMaxStaleness` in the same way;
a zero duration removes the bound for that call.

A context deadline bounds an individual call and overrides
`WithApplyTimeout`.
