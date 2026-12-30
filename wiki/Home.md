# msql

msql embeds a replicated SQL database in a Go program. Instances of the
program form a Raft cluster; each holds a full copy of the data in a local
SQLite database and exposes it as a standard `*sql.DB`.

## Pages

- [Getting started](Getting-Started.md): first node, first cluster.
- [Configuration](Configuration.md): every option.
- [Clustering and membership](Clustering.md): bootstrap, join, leave,
  discovery, failures.
- [Transactions and consistency](Transactions-and-Consistency.md): what a
  read sees, how transactions behave, which errors to handle.
- [Running across regions](Geo-Replication.md): layouts, costs, bounded
  staleness, recovery after losing a region.
- [Limitations](Limitations.md): what msql does not do.
- [Operations](Operations.md): sizing, security, storage, logging.
- [Kubernetes](Kubernetes.md): requirements for running in a StatefulSet.

## How it works

```
        application            application            application
            |                      |                      |
        *sql.DB                *sql.DB                *sql.DB
            |                      |                      |
   +--------+--------+    +--------+--------+    +--------+--------+
   | msql node (a)   |    | msql node (b)   |    | msql node (c)   |
   |  Raft follower  |<-->|  Raft leader    |<-->|  Raft follower  |
   |  local SQLite   |    |  local SQLite   |    |  local SQLite   |
   +-----------------+    +-----------------+    +-----------------+
```

- A **write** on any node is sent to the Raft leader, appended to the
  replicated log, and executed by every node against its local database
  once a majority has stored it.
- A **read** is served from the local database by default, or by the leader
  when a linearizable result is requested.
- A **read-write transaction** runs on the leader. Its statements are
  recorded and replicated as one log entry at commit.
- One TCP port per node carries both Raft traffic and requests forwarded
  between nodes.
