package msql

import (
	"crypto/tls"
	"log/slog"
	"time"

	"github.com/tpyle/msql/discovery"
)

// config collects everything set through options.
type config struct {
	nodeID            string
	dataDir           string
	inMemory          bool
	bindAddr          string
	advertiseAddr     string
	bootstrap         bool
	join              []string
	discoverer        discovery.Discoverer
	nonVoter          bool
	maxStaleness      time.Duration
	tls               *tls.Config
	secret            []byte
	logger            *slog.Logger
	consistency       ReadConsistency
	applyTimeout      time.Duration
	txTimeout         time.Duration
	joinTimeout       time.Duration
	snapshotInterval  time.Duration
	snapshotThreshold uint64
	heartbeatTimeout  time.Duration
	electionTimeout   time.Duration
	migrations        []Migration
}

// DefaultBindAddr is the listen address used when WithBindAddr is not given.
const DefaultBindAddr = ":7000"

// Option configures a Node. Options are passed to Open.
type Option func(*config)

// WithNodeID sets the unique, permanent identifier of the node within the
// cluster. A node must keep its ID across restarts. The default is the
// host name, which suits deployments with stable host names and one node
// per host.
func WithNodeID(id string) Option { return func(c *config) { c.nodeID = id } }

// WithDataDir sets the directory holding the node's Raft log, snapshots
// and database. It is required unless WithInMemory is used. A node that
// restarts with the same directory resumes its cluster membership.
func WithDataDir(dir string) Option { return func(c *config) { c.dataDir = dir } }

// WithInMemory keeps all Raft state in memory. The node loses its data and
// its membership when it stops, so this is meant for tests and for replicas
// that can afford to rejoin from scratch.
func WithInMemory() Option { return func(c *config) { c.inMemory = true } }

// WithBindAddr sets the host:port the node listens on for traffic from
// other nodes. The default is DefaultBindAddr. Port 0 picks a free port.
func WithBindAddr(addr string) Option { return func(c *config) { c.bindAddr = addr } }

// WithAdvertiseAddr sets the host:port other nodes use to reach this node.
// It is needed when the bind address is not reachable as is, for example
// behind NAT. By default the bind address is advertised; when that binds
// all interfaces, the first non-loopback IPv4 address of the host is used.
func WithAdvertiseAddr(addr string) Option { return func(c *config) { c.advertiseAddr = addr } }

// WithBootstrap makes the node create a new single node cluster when it has
// no existing state. Exactly one node of a new cluster must bootstrap; the
// others join it. The option is ignored on restart.
func WithBootstrap() Option { return func(c *config) { c.bootstrap = true } }

// WithJoin lists addresses of existing cluster members. A node without
// existing state contacts them, in order and repeatedly, until one adds it
// to the cluster. Any member works; the request is redirected to the
// leader.
func WithJoin(addrs ...string) Option {
	return func(c *config) { c.join = append(c.join, addrs...) }
}

// WithDiscovery sets a Discoverer that supplies addresses of existing
// cluster members, in addition to those given with WithJoin.
func WithDiscovery(d discovery.Discoverer) Option { return func(c *config) { c.discoverer = d } }

// WithNonVoter makes the node join as a non-voting replica. It receives all
// data and serves reads, but does not count towards the majority, so it can
// come and go without affecting write availability.
func WithNonVoter() Option { return func(c *config) { c.nonVoter = true } }

// WithTLSConfig encrypts and authenticates traffic between nodes with TLS.
// The configuration is used both for accepting and for dialing connections,
// so for mutual TLS it carries the node certificate, RootCAs, ClientCAs and
// ClientAuth. When ServerName is empty the dialed host name is verified.
func WithTLSConfig(cfg *tls.Config) Option { return func(c *config) { c.tls = cfg } }

// WithSharedSecret sets a secret every node of the cluster must hold. Nodes
// prove knowledge of it to each other when connecting; a node with a
// different secret cannot join or exchange data. The secret authenticates
// connections but does not encrypt them: combine it with WithTLSConfig on
// untrusted networks.
func WithSharedSecret(secret string) Option {
	return func(c *config) { c.secret = []byte(secret) }
}

// WithLogger sets the logger. The default is slog.Default. Routine Raft
// messages are logged at debug level.
func WithLogger(l *slog.Logger) Option { return func(c *config) { c.logger = l } }

// WithReadConsistency sets the default consistency of queries. The default
// is ReadLocal. It can be overridden per call with WithConsistency.
func WithReadConsistency(level ReadConsistency) Option {
	return func(c *config) { c.consistency = level }
}

// WithMaxStaleness limits how outdated a ReadLocal query or read-only
// transaction may be. A node that last heard from the leader longer ago
// than bound no longer answers from its own copy of the database: a query
// is passed to the leader if one is known, and otherwise fails right away
// with ErrStale, as does a read-only transaction. Without a bound, which
// is the default, a node cut off from the cluster keeps serving the data
// it has for as long as it runs. It can be overridden per call with
// WithStaleness. The bound applies to reads only: a statement that writes,
// such as INSERT ... RETURNING run as a query, is replicated as usual.
//
// The bound is on contact with the leader, which the leader keeps up with
// heartbeats several times per heartbeat timeout; a bound below that
// timeout sends reads to the leader for no reason. Contact does not mean
// the node has applied everything: one that is working through a backlog,
// for example right after joining, is in contact and still behind.
func WithMaxStaleness(bound time.Duration) Option {
	return func(c *config) { c.maxStaleness = bound }
}

// WithApplyTimeout bounds how long a single write, or the search for a
// leader, may take when the caller's context has no deadline. The default
// is 10 seconds.
func WithApplyTimeout(d time.Duration) Option { return func(c *config) { c.applyTimeout = d } }

// WithTxTimeout bounds how long a read-write transaction may stay open.
// Because such a transaction blocks all other writes in the cluster, one
// that exceeds the limit is rolled back. The default is 30 seconds. All
// nodes should use the same value.
func WithTxTimeout(d time.Duration) Option { return func(c *config) { c.txTimeout = d } }

// WithJoinTimeout bounds how long Open keeps trying to join the cluster and
// to apply migrations. The default is one minute.
func WithJoinTimeout(d time.Duration) Option { return func(c *config) { c.joinTimeout = d } }

// WithSnapshotInterval sets how often the node checks whether enough log
// has accumulated to take a snapshot. The default is two minutes.
func WithSnapshotInterval(d time.Duration) Option {
	return func(c *config) { c.snapshotInterval = d }
}

// WithSnapshotThreshold sets the number of log entries after which a
// snapshot is taken and the log is truncated. The default is 8192.
func WithSnapshotThreshold(entries uint64) Option {
	return func(c *config) { c.snapshotThreshold = entries }
}

// WithHeartbeatTimeout sets how long a follower waits without hearing from
// the leader before it starts an election. Lower values detect a failed
// leader faster but tolerate less network jitter. The default is one
// second. All nodes should use the same value.
func WithHeartbeatTimeout(d time.Duration) Option {
	return func(c *config) { c.heartbeatTimeout = d }
}

// WithElectionTimeout sets how long a candidate waits for votes before
// starting a new election. It must not be lower than the heartbeat timeout.
// The default is one second.
func WithElectionTimeout(d time.Duration) Option {
	return func(c *config) { c.electionTimeout = d }
}

// WithMigrations registers schema migrations that Open applies before it
// returns. See Migration.
func WithMigrations(migrations ...Migration) Option {
	return func(c *config) { c.migrations = append(c.migrations, migrations...) }
}
