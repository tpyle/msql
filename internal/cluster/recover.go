package cluster

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/hashicorp/raft"

	"github.com/tpyle/msql/internal/fsm"
	"github.com/tpyle/msql/internal/store"
	"github.com/tpyle/msql/internal/transport"
)

// recoverLockWait is how long Recover waits for the Raft log to be
// released before concluding that the node is still running.
const recoverLockWait = 2 * time.Second

// Recover rewrites the Raft state in cfg.DataDir so that the node, when it
// is started next, is the only member and sole voter of its cluster. It is
// the way out when a majority of the voters is lost for good: the node
// keeps the data it has, elects itself, and other nodes can join it.
//
// The node must not be running. Everything in its log is treated as
// committed, including writes that were never acknowledged, and writes the
// node had not received yet are lost. The node gets a new cluster
// identity, so the former members, should they run on with their own
// state, can no longer reach it; they remain a cluster of their own and
// must not be put back into service with their old data.
//
// Recover works on what the data directory holds. It fails for an
// in-memory node and for a directory without Raft state. The bind address
// needs a fixed port, since the node records its own address.
func Recover(cfg Config) error {
	if cfg.InMemory {
		return errors.New("cluster: an in-memory node has no state to recover")
	}
	if err := cfg.setDefaults(); err != nil {
		return err
	}
	addr, err := transport.AdvertiseFor(cfg.BindAddr, cfg.AdvertiseAddr)
	if err != nil {
		return fmt.Errorf("cluster: recover: %w", err)
	}
	if _, err := os.Stat(filepath.Join(cfg.DataDir, "raft", "raft.db")); err != nil {
		return fmt.Errorf("cluster: recover: %s holds no node state: %w", cfg.DataDir, err)
	}
	logger := newRaftLogger(cfg.Logger.With("node", cfg.NodeID))
	bolt, snaps, err := openRaftStores(cfg.DataDir, logger, recoverLockWait)
	if err != nil {
		return fmt.Errorf("%w (is the node still running?)", err)
	}
	defer func() { _ = bolt.Close() }()
	hasState, err := raft.HasExistingState(bolt, bolt, snaps)
	if err != nil {
		return fmt.Errorf("cluster: inspect raft state: %w", err)
	}
	if !hasState {
		return fmt.Errorf("cluster: recover: %s holds no node state", cfg.DataDir)
	}

	// The node gets a new identity first. Should the rewrite below fail
	// half way, the node is then cut off from its former cluster rather
	// than a member of it with altered state.
	id, err := transport.NewClusterID()
	if err != nil {
		return fmt.Errorf("cluster: recover: %w", err)
	}
	if err := storeClusterID(cfg.DataDir, id); err != nil {
		return err
	}

	// Raft replays the log into a state machine to take the snapshot the
	// recovered node starts from. That database is only scratch space, on
	// the same disk as the data because it is as large as the real one.
	scratch, err := os.MkdirTemp(cfg.DataDir, "recover-")
	if err != nil {
		return fmt.Errorf("cluster: recover: %w", err)
	}
	defer func() { _ = os.RemoveAll(scratch) }()
	db, err := store.Open(filepath.Join(scratch, "db"))
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()

	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(cfg.NodeID)
	rc.Logger = logger
	// The transport only names the node in the snapshot; nothing is sent.
	_, trans := raft.NewInmemTransport(raft.ServerAddress(addr))
	defer func() { _ = trans.Close() }()
	alone := raft.Configuration{Servers: []raft.Server{{
		Suffrage: raft.Voter,
		ID:       rc.LocalID,
		Address:  raft.ServerAddress(addr),
	}}}
	if err := raft.RecoverCluster(rc, fsm.New(db, filepath.Join(scratch, "tmp")), bolt, bolt, snaps, trans, alone); err != nil {
		return fmt.Errorf("cluster: recover: %w", err)
	}
	cfg.Logger.Warn("node state rewritten: the node is now the only member of its cluster", "node", cfg.NodeID, "addr", addr)
	return nil
}
