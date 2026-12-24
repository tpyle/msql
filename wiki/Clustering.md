# Clustering and membership

## Starting a cluster

One node bootstraps, the others join:

```go
msql.Open(msql.WithNodeID("a"), ..., msql.WithBootstrap())
msql.Open(msql.WithNodeID("b"), ..., msql.WithJoin(addrOfA))
msql.Open(msql.WithNodeID("c"), ..., msql.WithJoin(addrOfA, addrOfB))
```

`WithJoin` accepts any members; the request is redirected to the leader.
List several so joining still works when one of them is down. `Open` keeps
retrying until `WithJoinTimeout` expires and returns once the node is a
member and has caught up with the data that existed when it joined.

Do not bootstrap more than one node: two bootstrapped nodes are two separate
clusters and will not merge.

## Discovery

Instead of fixed addresses, a `discovery.Discoverer` can supply them:

```go
msql.WithDiscovery(discovery.DNS("myapp-headless.default.svc.cluster.local", 7000))
```

`discovery.Static`, `discovery.DNS` and `discovery.Func` are provided; the
interface has a single method, so custom sources (a cloud API, a file) are
easy to add. The discoverer is consulted on every join attempt, and a node's
own address in the result is ignored.

Discovery only answers "whom do I ask to join". Which node bootstraps is
still an explicit choice. In Kubernetes a common pattern is a StatefulSet
where pod `-0` uses `WithBootstrap` and all pods use `WithDiscovery`.

## Restarting

A node with a data directory keeps its identity. After `Close` or a crash,
start it again with the same ID and directory and it rejoins by itself; the
bootstrap and join options are ignored. If its address changed and join
addresses are configured, it announces the new address to the cluster.

After a restart `Open` waits until the node has rebuilt its database from
the log, so the application does not see a half-restored state. That needs
contact with the leader; if none is reachable within 10 seconds (or
`WithJoinTimeout`, if shorter) the node starts anyway and serves local reads
from whatever it has, catching up as soon as a leader appears. When
restarting a whole cluster, start the nodes together rather than one after
the other.

A node that lost its data directory can come back under the same ID with
the join options set; it is brought up to date like a new member. A new
node that reuses the address of a member that is gone replaces that member.

## Leaving

```go
node.Leave(ctx) // remove this node from the cluster, then shut down
```

If the leaving node is the leader it first hands leadership to another node.
`Leave` shuts the node down even when the removal could not be completed and
returns the error in that case.

## Removing a dead node

A node that disappears without `Leave` stays in the member list and keeps
counting towards the majority. If it is not coming back, evict it from any
healthy node:

```go
healthy.Remove(ctx, "id-of-dead-node")
```

msql never removes members on its own: it cannot tell a dead node from a
slow or partitioned one, and removing voters automatically can cost you the
ability to form a majority.

## Majorities

Writes need a majority of **voting** members to be reachable:

| Voters | Majority | Failures tolerated |
|---|---|---|
| 1 | 1 | 0 |
| 2 | 2 | 0 |
| 3 | 2 | 1 |
| 5 | 3 | 2 |

Without a majority, writes and linearizable reads fail with
`msql.ErrNoLeader` after the timeout; local reads continue to work.

If a majority is lost permanently, the remaining nodes cannot remove the
dead ones (that is itself a write). Recover by starting a fresh cluster and
reloading the data, which the surviving nodes can still read.

## Non-voting replicas

`WithNonVoter()` joins a node that replicates everything and serves reads
but has no vote. Such nodes can be added and removed freely without
changing the majority, which suits short-lived or autoscaled instances.
Writes made through them are forwarded like on any other node.

## Inspecting the cluster

```go
members, _ := node.Members()   // ID, Addr, Voter, Leader, Self
id, addr := node.Leader()
node.IsLeader()
node.WaitForLeader(ctx)
```
