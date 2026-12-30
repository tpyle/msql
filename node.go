// Package msql is a database/sql driver for a SQL database that is embedded
// in the application and replicated between its instances with the Raft
// consensus algorithm.
//
// Every instance of the program opens a Node. The nodes form a cluster,
// each holding a full copy of the data in a local SQLite database. Writes
// made through any node are replicated to all of them; reads are served
// locally. Nodes can join and leave while the cluster is running.
//
//	node, err := msql.Open(
//		msql.WithNodeID("a"),
//		msql.WithDataDir("/var/lib/app"),
//		msql.WithBindAddr(":7000"),
//		msql.WithBootstrap(), // first node; the others use WithJoin
//	)
//	if err != nil { ... }
//	defer node.Close()
//	db := node.DB() // a regular *sql.DB
//
// The SQL dialect is SQLite's. Because each node executes the SQL text of
// a write itself, writes must be deterministic: functions such as random()
// or datetime('now') are rejected with ErrNondeterministic and their values
// have to be passed as parameters instead.
package msql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/tpyle/msql/internal/cluster"
)

// Node is one member of the cluster. It owns the local copy of the
// database and the connections to the other members. A Node is safe for
// concurrent use.
type Node struct {
	c            *cluster.Cluster
	consistency  ReadConsistency
	maxStaleness time.Duration
	joinTimeout  contextTimeout
	db           *sql.DB
	closeOnce    sync.Once
}

// Member describes one node of the cluster.
type Member struct {
	// ID is the node's identifier.
	ID string
	// Addr is the address the node advertises to the others.
	Addr string
	// Voter reports whether the node counts towards the majority.
	Voter bool
	// Leader reports whether the node is the current leader.
	Leader bool
	// Self reports whether the entry describes the node that was asked.
	Self bool
}

// resolve applies the options and their defaults and returns the settings
// of the root package and of the engine.
func resolve(opts []Option) (config, cluster.Config, error) {
	cfg := config{bindAddr: DefaultBindAddr}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.nodeID == "" {
		host, err := os.Hostname()
		if err != nil {
			return cfg, cluster.Config{}, fmt.Errorf("msql: no node ID given and the host name is unavailable: %w", err)
		}
		cfg.nodeID = host
	}
	if cfg.logger == nil {
		cfg.logger = slog.Default()
	}
	cc := cluster.Config{
		NodeID:            cfg.nodeID,
		DataDir:           cfg.dataDir,
		InMemory:          cfg.inMemory,
		BindAddr:          cfg.bindAddr,
		AdvertiseAddr:     cfg.advertiseAddr,
		Bootstrap:         cfg.bootstrap,
		Join:              cfg.join,
		NonVoter:          cfg.nonVoter,
		TLS:               cfg.tls,
		Secret:            cfg.secret,
		Logger:            cfg.logger,
		ApplyTimeout:      cfg.applyTimeout,
		TxTimeout:         cfg.txTimeout,
		JoinTimeout:       cfg.joinTimeout,
		SnapshotInterval:  cfg.snapshotInterval,
		SnapshotThreshold: cfg.snapshotThreshold,
		HeartbeatTimeout:  cfg.heartbeatTimeout,
		ElectionTimeout:   cfg.electionTimeout,
	}
	if cfg.discoverer != nil {
		cc.Discover = cfg.discoverer.Discover
	}
	return cfg, cc, nil
}

// Open starts a node configured by the given options and makes it part of
// a cluster:
//
//   - a node whose data directory already holds state resumes its
//     membership;
//   - otherwise, with WithBootstrap, it forms a new single node cluster;
//   - otherwise it joins the cluster reachable through WithJoin or
//     WithDiscovery.
//
// Open returns once the node is a member and, if WithMigrations was used,
// the migrations have been applied.
func Open(opts ...Option) (*Node, error) {
	cfg, cc, err := resolve(opts)
	if err != nil {
		return nil, err
	}
	migrations, err := sortMigrations(cfg.migrations)
	if err != nil {
		return nil, err
	}
	c, err := cluster.New(cc)
	if err != nil {
		return nil, fmt.Errorf("msql: %w", convertErr(err))
	}
	n := &Node{c: c, consistency: cfg.consistency, maxStaleness: cfg.maxStaleness, joinTimeout: contextTimeout(cfg.joinTimeout)}
	n.db = sql.OpenDB(&connector{n: n})
	if len(migrations) > 0 {
		ctx, cancel := n.joinTimeout.context()
		defer cancel()
		if err := n.migrate(ctx, migrations); err != nil {
			_ = n.Close()
			return nil, err
		}
	}
	return n, nil
}

// DB returns the database handle of the node. All handles returned by one
// Node share a connection pool. The handle is closed by Close and Leave.
func (n *Node) DB() *sql.DB { return n.db }

// Connector returns a driver.Connector for use with sql.OpenDB, for callers
// that want a separate connection pool.
func (n *Node) Connector() driver.Connector { return &connector{n: n} }

// ID returns the node's identifier.
func (n *Node) ID() string { return n.c.ID() }

// Addr returns the address the node advertises to other nodes. It is the
// address to pass to WithJoin on nodes that should join through this one.
func (n *Node) Addr() string { return n.c.Addr() }

// ClusterID returns the identity of the cluster the node belongs to. All
// members of a cluster report the same value, and nodes of different
// clusters refuse to talk to each other even when they share a secret.
// The identity is created when a cluster is bootstrapped and replaced by
// Recover. It is empty for a cluster created by a version of msql that
// did not have identities, until that cluster is recovered.
func (n *Node) ClusterID() string { return n.c.ClusterID() }

// IsLeader reports whether the node currently is the cluster leader.
func (n *Node) IsLeader() bool { return n.c.IsLeader() }

// Leader returns the ID and address of the current leader. Both are empty
// while the cluster has no leader.
func (n *Node) Leader() (id, addr string) { return n.c.Leader() }

// WaitForLeader blocks until the cluster has elected a leader or ctx is
// done.
func (n *Node) WaitForLeader(ctx context.Context) error {
	return convertErr(n.c.WaitForLeader(ctx))
}

// LeaderContact returns how long ago the node last heard from the leader,
// which is what WithMaxStaleness compares against. It is zero on the
// leader itself. ok is false when the node has not heard from a leader
// since it started. Useful for health and readiness checks.
func (n *Node) LeaderContact() (age time.Duration, ok bool) { return n.c.LeaderContact() }

// Members lists the nodes of the cluster as currently known to this node.
func (n *Node) Members() ([]Member, error) {
	ms, err := n.c.Members()
	if err != nil {
		return nil, convertErr(err)
	}
	out := make([]Member, len(ms))
	for i, m := range ms {
		out[i] = Member{ID: m.ID, Addr: m.Addr, Voter: m.Voter, Leader: m.Leader, Self: m.Current}
	}
	return out, nil
}

// Remove evicts the node with the given ID from the cluster. Use it for
// nodes that are gone for good without having called Leave: while a dead
// voter stays a member it keeps counting towards the majority needed for
// writes. Remove can be called on any node and succeeds if the ID is not a
// member.
func (n *Node) Remove(ctx context.Context, id string) error {
	return convertErr(n.c.Remove(ctx, id))
}

// TransferLeadership makes the voting node with the given ID the leader.
// With an empty ID the leader hands over to whichever other voter is most
// up to date. It can be called on any node.
//
// Every write passes through the leader, so where the leader runs decides
// how far writes travel. msql does not choose a location by itself; a
// program that wants the leader in a particular place calls this, for
// example from a node that notices it is in the preferred location and not
// the leader. Writes pause briefly during the handover, and read-write
// transactions that were open fail with ErrLeadershipLost.
func (n *Node) TransferLeadership(ctx context.Context, id string) error {
	return convertErr(n.c.TransferLeadership(ctx, id))
}

// Close shuts the node down but keeps it a member of the cluster, which is
// what a node that will restart with the same data directory wants. The
// other members keep expecting it back.
func (n *Node) Close() error {
	var err error
	n.closeOnce.Do(func() {
		err = errors.Join(n.db.Close(), convertErr(n.c.Close()))
	})
	return err
}

// Leave removes the node from the cluster and shuts it down. Use it when
// the instance goes away permanently, for example when scaling down. The
// node is shut down even if the removal fails, in which case the error is
// returned and another node should call Remove.
func (n *Node) Leave(ctx context.Context) error {
	var err error
	n.closeOnce.Do(func() {
		err = errors.Join(n.db.Close(), convertErr(n.c.Leave(ctx)))
	})
	return err
}
