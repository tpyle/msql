# Running across regions

msql has one leader, and every write passes through it. Inside one data
centre that is invisible. Across regions it decides how fast everything
is, so the layout of the cluster has to be chosen deliberately. This page
describes the layouts that work, what each operation costs in them, and
the options that exist for this case.

## What msql does and does not offer

- Every region can **read** locally, with a limit on how outdated the
  answer may be.
- Every region can **write**, at the cost of the distance to the leader.
- A cluster can **continue after losing a region**, automatically or by
  hand depending on the layout.
- Writes are **not** local in every region. There is no multi-leader mode
  and no conflict resolution: two regions never accept conflicting writes,
  which is what keeps constraints, transactions and linearizable reads
  meaningful. If each region mostly writes its own data, run one cluster
  per region for that data (several nodes can live in one program) and
  keep only the truly shared data in a cluster that spans regions.

## Layouts

### One voting region, replicas elsewhere

```
   region A (votes)                      region B            region C
   +------+  +------+  +------+          +----------+        +----------+
   | a1   |  | a2   |  | a3   |  ----->  | b1       |        | c1       |
   | voter|  | voter|  | voter|  ----->  | non-voter|        | non-voter|
   +------+  +------+  +------+          +----------+        +----------+
```

Three or five voters close to each other, and `WithNonVoter()` nodes
everywhere else. A write is committed by region A alone, so it is as fast
as in a single data centre; the replicas receive it a moment later. Nodes
in B and C read locally and send their writes to A.

Losing B or C affects nobody else. Losing A stops all writes until A is
back or one replica is promoted by hand (see below).

Choose this when writes come mostly from one region, or when write latency
matters more than surviving the loss of the main region without manual
action.

### Voters in three regions

One voter (or more) in each of three regions. Any one region can be lost
and the other two elect a leader and carry on without intervention.

The price: every write waits for the leader to hear from the nearest other
region, and the leader can end up in any region. Use
`Node.TransferLeadership` to keep it where most writes come from, for
example by having the nodes of the preferred region call it when they see
that the leader is elsewhere:

```go
if id, _ := node.Leader(); id != "" && !inPreferredRegion(id) {
    _ = node.TransferLeadership(ctx, node.ID())
}
```

msql does not place the leader by itself. Two regions are not enough for
this layout: whichever holds the minority of voters cannot continue alone.

## What things cost

"Hop" is one round trip between the calling node and the leader; "quorum"
is one round trip between the leader and the nearest majority of voters.

| Operation | Cost |
|---|---|
| Local read (`ReadLocal`) | nothing; served by the node |
| Local read right after a write on the same node | 1 hop until the node has caught up with its own write |
| Linearizable read | 1 hop + quorum |
| Write (`Exec`, `ExecBatch`) | 1 hop + quorum |
| Read-write transaction | 1 hop per statement, + quorum at commit; all other writes in the cluster wait meanwhile |
| Read-only transaction under `ReadLocal` | nothing |

On the leader a hop is free. With all voters in one region the quorum is
practically free as well.

## Avoid read-write transactions from far away

A read-write transaction holds the cluster-wide write lock from `Begin` to
`Commit`. Started in another region, each of its statements travels to the
leader and back while every other writer waits. Five statements over a
150 ms link block the cluster for the better part of a second.

Use `Node.ExecBatch` instead wherever the logic can be expressed without
reading in between:

```go
_, err := node.ExecBatch(ctx,
    msql.Statement{SQL: "UPDATE accounts SET balance = balance - ? WHERE id = ?", Args: []any{amount, from}},
    msql.Statement{SQL: "UPDATE accounts SET balance = balance + ? WHERE id = ?", Args: []any{amount, to}},
)
```

The batch reaches the leader in one hop and is applied as a unit: if any
statement fails, for example on a `CHECK` or `UNIQUE` constraint, none
takes effect. Conditions go into the SQL (`UPDATE ... WHERE`,
`INSERT ... SELECT ... WHERE`, constraints) instead of into Go code
between statements.

## Bounding how outdated a read may be

A replica that loses its connection to the leader keeps answering local
reads from the data it has, indefinitely and without any sign. Where that
is not acceptable, set a bound:

```go
msql.WithMaxStaleness(5 * time.Second)           // for the node
ctx = msql.WithStaleness(ctx, 30 * time.Second)  // for one call
ctx = msql.WithStaleness(ctx, 0)                 // no bound for one call
```

A node that last heard from the leader longer ago than the bound stops
answering from its own data. A query is passed to the leader if the node
still knows one, and otherwise fails immediately with `msql.ErrStale`; a
read-only transaction fails with `msql.ErrStale`. The program decides what
to do then: fail the request, or repeat it without a bound and tell the
user the data may be old.

Things to know:

- The bound applies to reads. A statement that writes is replicated as
  usual, also when it is run as a query (`INSERT ... RETURNING`).
- The leader contacts every node several times per heartbeat timeout. A
  bound shorter than `WithHeartbeatTimeout` trips for no reason.
- The bound is about contact, not about content. A node that is connected
  but still working through a backlog, such as one that has just joined,
  is within the bound and behind. For a read that must reflect a specific
  earlier write made elsewhere, use `ReadLinearizable`.
- `Node.LeaderContact()` returns the same measurement, for health and
  readiness checks: take a replica out of the load balancer when it has
  been out of contact for too long.

## Timeouts for slow links

`WithHeartbeatTimeout` and `WithElectionTimeout` apply to all nodes alike
and should be the same everywhere.

- With all voters in one region the defaults (one second) are fine: only
  voters take part in elections, and a slow link to a replica does not
  cause any.
- With voters in several regions, set both to several times the slowest
  round trip between voters, and not below the default. Too low a value
  causes needless elections, each of which interrupts writes; a higher
  value only lengthens the pause after a leader really fails.
- `WithApplyTimeout` (10 seconds) bounds a write including the search for
  a leader. It rarely needs changing.

## After losing the voting region

When the majority of voters is gone for good, the remaining nodes cannot
elect a leader. They still serve unbounded local reads, and writes fail
with `msql.ErrNoLeader`. If the region is only unreachable, wait: nothing
is lost and the cluster resumes when it returns.

If it is not coming back, continue on a surviving node:

1. Choose the survivor that is most up to date. Stop it, and stop the
   other survivors.
2. Run `msql.Recover` with that node's options, in place of `msql.Open`:

   ```go
   if err := msql.Recover(opts...); err != nil { ... }
   ```

   It rewrites the node's data directory so that the node is the only
   member of its cluster, and returns. The node needs a data directory and
   a bind address with a fixed port.
3. Start the node normally, without `WithNonVoter`. It becomes the leader
   and accepts writes.
4. Erase the data directories of the other survivors and start them with
   `WithJoin` pointing at the recovered node. Add voters until there are
   three again.
5. Keep the lost nodes from serving their old data. `Recover` gives the
   node a new cluster identity, so nodes of the lost region that come
   back cannot reach the recovered cluster or draw it back in. One that
   is told to join it is refused and logs an error. They do still form the old cluster among
   themselves, and a program attached to them would read and write the
   old data. Erase their data directories and let them join as new
   nodes.

What this costs: writes that the lost region had acknowledged but not yet
sent to the survivor are gone, and writes the survivor had received but
that were never acknowledged take effect. Both are limited to the last
moments before the loss. `Recover` cannot be undone, so run it once, by
hand or from tooling that makes sure it runs once, and never as part of a
normal start.

`examples/geo` in the repository runs through all of this in one process.
