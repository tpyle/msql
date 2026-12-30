// Package cluster ties the local database, the Raft state machine and the
// network transport into one replicated SQL node. It routes writes to the
// Raft leader, serves reads, runs interactive transactions on the leader and
// manages cluster membership.
package cluster

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"go.etcd.io/bbolt"
	"golang.org/x/sync/semaphore"

	"github.com/tpyle/msql/internal/command"
	"github.com/tpyle/msql/internal/fsm"
	"github.com/tpyle/msql/internal/store"
	"github.com/tpyle/msql/internal/transport"
)

// Config configures a Cluster node.
type Config struct {
	// NodeID uniquely and permanently identifies the node in the cluster.
	NodeID string
	// DataDir holds the Raft log, snapshots and the local database.
	DataDir string
	// InMemory keeps Raft state in memory and the database in a temporary
	// directory; nothing survives a restart. DataDir is ignored.
	InMemory bool
	// BindAddr is the host:port to listen on.
	BindAddr string
	// AdvertiseAddr is the host:port other nodes use to reach this node.
	AdvertiseAddr string
	// Bootstrap creates a new single node cluster when the node has no
	// existing state.
	Bootstrap bool
	// Join lists addresses of existing cluster members to join through.
	Join []string
	// Discover returns additional addresses of existing cluster members.
	Discover func(ctx context.Context) ([]string, error)
	// NonVoter joins the node as a replica that does not vote.
	NonVoter bool
	// TLS enables TLS between nodes.
	TLS *tls.Config
	// Secret is the shared secret nodes authenticate each other with.
	Secret []byte
	// Logger receives log output. Nil discards it.
	Logger *slog.Logger
	// ApplyTimeout bounds a single replicated write. Zero means 10 seconds.
	ApplyTimeout time.Duration
	// TxTimeout bounds the lifetime of an interactive transaction. Zero
	// means 30 seconds.
	TxTimeout time.Duration
	// JoinTimeout bounds joining the cluster at startup. Zero means one
	// minute.
	JoinTimeout time.Duration
	// SnapshotInterval is how often Raft checks whether to snapshot. Zero
	// keeps the Raft default.
	SnapshotInterval time.Duration
	// SnapshotThreshold is the number of log entries after which a snapshot
	// is taken. Zero keeps the Raft default.
	SnapshotThreshold uint64
	// TrailingLogs is the number of log entries kept after a snapshot. Zero
	// keeps the Raft default.
	TrailingLogs uint64
	// HeartbeatTimeout is the time without leader contact after which a
	// follower starts an election. Zero keeps the Raft default.
	HeartbeatTimeout time.Duration
	// ElectionTimeout is the time a candidate waits for votes. Zero keeps
	// the Raft default.
	ElectionTimeout time.Duration
}

func (c *Config) setDefaults() error {
	if c.NodeID == "" {
		return errors.New("cluster: a node ID is required")
	}
	if c.DataDir == "" && !c.InMemory {
		return errors.New("cluster: a data directory is required unless running in memory")
	}
	if c.BindAddr == "" {
		return errors.New("cluster: a bind address is required")
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
	if c.ApplyTimeout <= 0 {
		c.ApplyTimeout = 10 * time.Second
	}
	if c.TxTimeout <= 0 {
		c.TxTimeout = 30 * time.Second
	}
	if c.JoinTimeout <= 0 {
		c.JoinTimeout = time.Minute
	}
	return nil
}

// writerWeight is the semaphore weight held by an interactive transaction.
// Ordinary writes hold weight 1, so any number of them run concurrently
// while a transaction excludes them all.
const writerWeight = 1 << 30

// Member describes one server of the cluster.
type Member struct {
	ID      string
	Addr    string
	Voter   bool
	Leader  bool
	Current bool
}

// Cluster is one node of the replicated database.
type Cluster struct {
	cfg     Config
	log     *slog.Logger
	baseDir string

	store     *store.Store
	fsm       *fsm.FSM
	trans     *transport.Transport
	raft      *raft.Raft
	raftTrans *raft.NetworkTransport
	boltStore *raftboltdb.BoltStore

	// writeLock serializes interactive transactions against all other
	// writes proposed by this node while it is leader.
	writeLock *semaphore.Weighted
	// hasState reports whether the node found Raft state on disk when it
	// started, which makes it a member of a cluster already.
	hasState bool
	// replayTarget is the log index of the newest write found on disk at
	// startup.
	replayTarget uint64
	// barrierTerm is the Raft term for which this node, as leader, is known
	// to have applied every entry of earlier terms.
	barrierTerm atomic.Uint64
	// writeIndex is the highest log index of a write acknowledged to a
	// caller on this node. Local reads wait for it; see noteWrite.
	writeIndex atomic.Uint64

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	txMu sync.Mutex
	txs  map[*leaderTx]struct{}

	pool *connPool

	closeOnce sync.Once
	closeErr  error
	closed    atomic.Bool
}

// New starts a node. Depending on the configuration and on whether the node
// has existing state it bootstraps a new cluster, joins an existing one or
// simply resumes its previous membership. New returns once the node is part
// of a cluster. A restarted node additionally waits, for a bounded time,
// until it has rebuilt its database from the log.
func New(cfg Config) (*Cluster, error) {
	if err := cfg.setDefaults(); err != nil {
		return nil, err
	}
	c := &Cluster{
		cfg:       cfg,
		log:       cfg.Logger.With("node", cfg.NodeID),
		writeLock: semaphore.NewWeighted(writerWeight),
		txs:       make(map[*leaderTx]struct{}),
	}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	hasState, err := c.start()
	if err != nil {
		_ = c.Close()
		return nil, err
	}
	if err := c.enterCluster(hasState); err != nil {
		_ = c.Close()
		return nil, err
	}
	return c, nil
}

// start opens the stores, the transport and Raft. It reports whether the
// node already had Raft state on disk.
func (c *Cluster) start() (hasState bool, err error) {
	cfg := c.cfg
	c.baseDir = cfg.DataDir
	if cfg.InMemory {
		if c.baseDir, err = os.MkdirTemp("", "msql-"); err != nil {
			return false, fmt.Errorf("cluster: create temporary directory: %w", err)
		}
	}
	if c.store, err = store.Open(filepath.Join(c.baseDir, "db")); err != nil {
		return false, err
	}
	c.fsm = fsm.New(c.store, filepath.Join(c.baseDir, "tmp"))

	c.trans, err = transport.Listen(transport.Config{
		BindAddr:      cfg.BindAddr,
		AdvertiseAddr: cfg.AdvertiseAddr,
		TLS:           cfg.TLS,
		Secret:        cfg.Secret,
	})
	if err != nil {
		return false, err
	}
	c.pool = newConnPool(c.trans)
	logger := newRaftLogger(c.log)

	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(cfg.NodeID)
	rc.Logger = logger
	if cfg.HeartbeatTimeout > 0 {
		rc.HeartbeatTimeout = cfg.HeartbeatTimeout
		rc.LeaderLeaseTimeout = cfg.HeartbeatTimeout / 2
		if rc.ElectionTimeout < rc.HeartbeatTimeout {
			rc.ElectionTimeout = rc.HeartbeatTimeout
		}
	}
	if cfg.ElectionTimeout > 0 {
		rc.ElectionTimeout = cfg.ElectionTimeout
	}
	if cfg.SnapshotInterval > 0 {
		rc.SnapshotInterval = cfg.SnapshotInterval
	}
	if cfg.SnapshotThreshold > 0 {
		rc.SnapshotThreshold = cfg.SnapshotThreshold
	}
	if cfg.TrailingLogs > 0 {
		rc.TrailingLogs = cfg.TrailingLogs
	}
	if err := raft.ValidateConfig(rc); err != nil {
		return false, fmt.Errorf("cluster: invalid raft configuration: %w", err)
	}

	var (
		logs   raft.LogStore
		stable raft.StableStore
		snaps  raft.SnapshotStore
	)
	if cfg.InMemory {
		mem := raft.NewInmemStore()
		logs, stable, snaps = mem, mem, raft.NewInmemSnapshotStore()
	} else {
		if c.boltStore, snaps, err = openRaftStores(c.baseDir, logger, 0); err != nil {
			return false, err
		}
		logs, stable = c.boltStore, c.boltStore
	}

	c.raftTrans = raft.NewNetworkTransportWithConfig(&raft.NetworkTransportConfig{
		Stream:  c.trans.RaftLayer(),
		MaxPool: 3,
		Timeout: 10 * time.Second,
		Logger:  logger,
	})

	if hasState, err = raft.HasExistingState(logs, stable, snaps); err != nil {
		return false, fmt.Errorf("cluster: inspect raft state: %w", err)
	}
	c.hasState = hasState
	if err := c.initClusterID(); err != nil {
		return false, err
	}
	if hasState {
		c.replayTarget = lastCommandIndex(logs)
	}
	if !hasState && cfg.Bootstrap {
		servers := raft.Configuration{Servers: []raft.Server{{
			Suffrage: raft.Voter,
			ID:       rc.LocalID,
			Address:  raft.ServerAddress(c.trans.Addr()),
		}}}
		if err := raft.BootstrapCluster(rc, logs, stable, snaps, c.raftTrans, servers); err != nil {
			return false, fmt.Errorf("cluster: bootstrap: %w", err)
		}
	}
	if c.raft, err = raft.NewRaft(rc, c.fsm, logs, stable, snaps, c.raftTrans); err != nil {
		return false, fmt.Errorf("cluster: start raft: %w", err)
	}
	c.trans.Serve(c.handleConn)

	c.wg.Add(1)
	go c.monitorLeadership()
	return hasState, nil
}

// openRaftStores opens the durable Raft state kept below baseDir: the log
// and vote in one file, and the snapshots. lockWait bounds the wait for
// another process that has the log open; zero waits indefinitely.
func openRaftStores(baseDir string, logger hclog.Logger, lockWait time.Duration) (*raftboltdb.BoltStore, raft.SnapshotStore, error) {
	raftDir := filepath.Join(baseDir, "raft")
	if err := os.MkdirAll(raftDir, 0o700); err != nil {
		return nil, nil, fmt.Errorf("cluster: create raft directory: %w", err)
	}
	opts := raftboltdb.Options{Path: filepath.Join(raftDir, "raft.db")}
	if lockWait > 0 {
		opts.BoltOptions = &bbolt.Options{Timeout: lockWait}
	}
	bolt, err := raftboltdb.New(opts)
	if err != nil {
		return nil, nil, fmt.Errorf("cluster: open raft log: %w", err)
	}
	snaps, err := raft.NewFileSnapshotStoreWithLogger(raftDir, 2, logger)
	if err != nil {
		_ = bolt.Close()
		return nil, nil, fmt.Errorf("cluster: open snapshot store: %w", err)
	}
	return bolt, snaps, nil
}

// enterCluster makes a freshly started node a cluster member.
func (c *Cluster) enterCluster(hasState bool) error {
	wantsJoin := len(c.cfg.Join) > 0 || c.cfg.Discover != nil
	switch {
	case hasState:
		if wantsJoin {
			// The node is already a member; announce it again in the
			// background in case its address changed while it was down.
			c.wg.Add(1)
			go func() {
				defer c.wg.Done()
				ctx, cancel := context.WithTimeout(c.ctx, c.cfg.JoinTimeout)
				defer cancel()
				switch _, err := c.join(ctx); {
				case err == nil || c.ctx.Err() != nil:
				case command.IsKind(err, command.ErrWrongCluster):
					c.log.Error("the addresses this node was given belong to a different cluster than its data; it continues as a member of its own", "error", err)
				default:
					c.log.Warn("could not re-announce node to the cluster", "error", err)
				}
			}()
		}
		c.waitReplayed()
		return nil
	case c.cfg.Bootstrap:
		return nil
	case !wantsJoin:
		return errors.New("cluster: node has no existing state: either bootstrap a new cluster or provide addresses to join")
	}
	ctx, cancel := context.WithTimeout(c.ctx, c.cfg.JoinTimeout)
	defer cancel()
	index, err := c.join(ctx)
	if err != nil {
		return fmt.Errorf("cluster: join: %w", err)
	}
	// Catch up with the state the leader had at join time so the first
	// local reads are not served from an empty database.
	if err := c.fsm.WaitApplied(ctx, index); err != nil {
		c.log.Warn("node joined but is still catching up", "error", err)
	}
	return nil
}

// maxReplayWait bounds how long a restarted node waits to catch up.
const maxReplayWait = 10 * time.Second

// lastCommandIndex returns the index of the newest write in the log, or
// zero when the log holds none.
func lastCommandIndex(logs raft.LogStore) uint64 {
	first, err := logs.FirstIndex()
	if err != nil || first == 0 {
		return 0
	}
	last, err := logs.LastIndex()
	if err != nil {
		return 0
	}
	for i := last; i >= first; i-- {
		var entry raft.Log
		if err := logs.GetLog(i, &entry); err == nil && entry.Type == raft.LogCommand {
			return i
		}
	}
	return 0
}

// waitReplayed blocks until a restarted node has re-applied the writes it
// had on disk, so that local reads do not observe a partially rebuilt
// database. Entries can only be applied once the node has heard from a
// leader (or became one), so the wait is bounded: without a reachable
// majority the node still starts and serves whatever state it has rebuilt.
func (c *Cluster) waitReplayed() {
	limit := min(c.cfg.JoinTimeout, maxReplayWait)
	ctx, cancel := context.WithTimeout(c.ctx, limit)
	defer cancel()
	if err := c.fsm.WaitApplied(ctx, c.replayTarget); err != nil && c.ctx.Err() == nil {
		c.log.Warn("node started before it caught up with the cluster; local reads may be stale", "waited", limit)
	}
}

// monitorLeadership aborts interactive transactions when this node stops
// being the leader: their writes can no longer be committed.
func (c *Cluster) monitorLeadership() {
	defer c.wg.Done()
	ch := c.raft.LeaderCh()
	for {
		select {
		case leader := <-ch:
			if !leader {
				c.abortTxs(command.Errorf(command.ErrLeadershipLost, "leadership was lost during the transaction"))
			}
		case <-c.ctx.Done():
			return
		}
	}
}

func (c *Cluster) abortTxs(reason *command.Error) {
	c.txMu.Lock()
	txs := make([]*leaderTx, 0, len(c.txs))
	for tx := range c.txs {
		txs = append(txs, tx)
	}
	c.txMu.Unlock()
	for _, tx := range txs {
		tx.abort(reason)
	}
}

// ID returns the node ID.
func (c *Cluster) ID() string { return c.cfg.NodeID }

// Addr returns the address other nodes use to reach this node.
func (c *Cluster) Addr() string { return c.trans.Addr() }

// IsLeader reports whether this node currently believes it is the leader.
func (c *Cluster) IsLeader() bool { return c.raft.State() == raft.Leader }

// Leader returns the ID and address of the current leader, or empty strings
// when there is none.
func (c *Cluster) Leader() (id, addr string) {
	a, i := c.raft.LeaderWithID()
	return string(i), string(a)
}

// WaitForLeader blocks until the cluster has a leader or ctx is done.
func (c *Cluster) WaitForLeader(ctx context.Context) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, addr := c.Leader(); addr != "" {
			return nil
		}
		select {
		case <-ctx.Done():
			return command.Errorf(command.ErrNoLeader, "no leader elected: %v", ctx.Err())
		case <-c.ctx.Done():
			return errClosed
		case <-ticker.C:
		}
	}
}

// AppliedIndex returns the log index of the last write applied to the local
// database.
func (c *Cluster) AppliedIndex() uint64 { return c.fsm.AppliedIndex() }

// Snapshot forces a Raft snapshot of the local state.
func (c *Cluster) Snapshot() error {
	return c.raft.Snapshot().Error()
}

var errClosed = command.Errorf(command.ErrClosed, "node is closed")

// Close shuts the node down without removing it from the cluster.
func (c *Cluster) Close() error {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		c.cancel()
		c.abortTxs(errClosed)
		var errs []error
		if c.raft != nil {
			errs = append(errs, c.raft.Shutdown().Error())
		}
		if c.raftTrans != nil {
			errs = append(errs, c.raftTrans.Close())
		}
		if c.pool != nil {
			c.pool.close()
		}
		if c.trans != nil {
			errs = append(errs, c.trans.Close())
		}
		c.wg.Wait()
		if c.boltStore != nil {
			errs = append(errs, c.boltStore.Close())
		}
		if c.store != nil {
			errs = append(errs, c.store.Close())
		}
		if c.cfg.InMemory && c.baseDir != "" {
			errs = append(errs, os.RemoveAll(c.baseDir))
		}
		c.closeErr = errors.Join(errs...)
	})
	return c.closeErr
}

// mapRaftErr converts an error returned by a Raft future. ambiguous states
// whether the operation could have been committed even though it failed.
func mapRaftErr(err error, leader string) *command.Error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, raft.ErrNotLeader), errors.Is(err, raft.ErrLeadershipTransferInProgress):
		return &command.Error{Kind: command.ErrNotLeader, Msg: "node is not the leader", Leader: leader}
	case errors.Is(err, raft.ErrLeadershipLost):
		return command.Errorf(command.ErrResultUnknown, "leadership was lost while the write was in flight; it may or may not have been applied")
	case errors.Is(err, raft.ErrRaftShutdown):
		return errClosed
	case errors.Is(err, raft.ErrEnqueueTimeout):
		return command.Errorf(command.ErrTimeout, "timed out waiting to enqueue the write")
	default:
		return command.Errorf(command.ErrInternal, "raft: %v", err)
	}
}

// newRaftLogger adapts a slog.Logger to the hclog interface Raft expects.
// Raft's informational messages are reported at debug level.
func newRaftLogger(l *slog.Logger) hclog.Logger {
	il := hclog.NewInterceptLogger(&hclog.LoggerOptions{
		Name:   "raft",
		Output: io.Discard,
		Level:  hclog.Debug,
	})
	il.RegisterSink(slogSink{l})
	return il
}

type slogSink struct{ l *slog.Logger }

// Accept implements hclog.SinkAdapter.
func (s slogSink) Accept(name string, level hclog.Level, msg string, args ...any) {
	lvl := slog.LevelDebug
	switch level {
	case hclog.Warn:
		lvl = slog.LevelWarn
	case hclog.Error:
		lvl = slog.LevelError
	}
	s.l.Log(context.Background(), lvl, msg, append([]any{"component", name}, args...)...)
}
