package cluster

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/hashicorp/raft"

	"github.com/tpyle/msql/internal/command"
	"github.com/tpyle/msql/internal/transport"
)

// joinTargets returns the addresses to contact for joining, excluding this
// node's own address.
func (c *Cluster) joinTargets(ctx context.Context) []string {
	seen := map[string]bool{c.trans.Addr(): true}
	var out []string
	add := func(addrs []string) {
		for _, a := range addrs {
			if a != "" && !seen[a] {
				seen[a] = true
				out = append(out, a)
			}
		}
	}
	add(c.cfg.Join)
	if c.cfg.Discover != nil {
		addrs, err := c.cfg.Discover(ctx)
		if err != nil {
			c.log.Warn("discovery failed", "error", err)
		}
		add(addrs)
	}
	return out
}

// join asks an existing member to add this node to the cluster, retrying
// until ctx is done. It returns the leader's applied index at join time.
//
// A node without state first takes over the identity of the cluster it is
// about to join. A node with state keeps its own, and is turned away by
// any other cluster; when every address belongs to another cluster there
// is nothing to wait for and join fails at once.
func (c *Cluster) join(ctx context.Context) (uint64, error) {
	lastErr := errors.New("no addresses to join")
	backoff := 20 * time.Millisecond
	for {
		targets := c.joinTargets(ctx)
		foreign := 0
		for _, addr := range targets {
			if !c.hasState {
				if err := c.adoptClusterID(ctx, addr); err != nil {
					lastErr = fmt.Errorf("%s: %w", addr, err)
					continue
				}
			}
			req := &request{
				Op: opJoin, ID: c.cfg.NodeID, Addr: c.trans.Addr(), Voter: !c.cfg.NonVoter,
				ClusterID: c.ClusterID(),
			}
			// Follow at most a few redirects to the leader.
			for hop := 0; hop < 3 && addr != ""; hop++ {
				rep, _, err := c.callAddr(ctx, addr, req)
				if err != nil {
					lastErr = fmt.Errorf("%s: %w", addr, err)
					if errors.Is(err, transport.ErrWrongCluster) {
						foreign++
					}
					break
				}
				if rep.Err == nil {
					return rep.Index, nil
				}
				lastErr = fmt.Errorf("%s: %w", addr, rep.Err)
				if command.IsKind(rep.Err, command.ErrWrongCluster) {
					foreign++
				}
				if !isNotLeader(rep.Err) || rep.Err.Leader == addr {
					break
				}
				addr = rep.Err.Leader
			}
		}
		if len(targets) > 0 && foreign == len(targets) {
			return 0, command.Errorf(command.ErrWrongCluster,
				"this node has data of a different cluster than the one it was told to join; erase its data directory to let it join as a new node (last error: %v)", lastErr)
		}
		select {
		case <-ctx.Done():
			return 0, fmt.Errorf("%w (last error: %v)", ctx.Err(), lastErr)
		case <-time.After(backoff):
		}
		if backoff < time.Second {
			backoff *= 2
		}
	}
}

// leaderJoin adds a server to the cluster configuration. A known ID gets
// its address and suffrage updated; a different member that still claims
// the same address is removed.
func (c *Cluster) leaderJoin(id, addr string, voter bool) *reply {
	if id == "" || addr == "" {
		return &reply{Err: command.Errorf(command.ErrInternal, "join requires a node ID and an address")}
	}
	cf := c.raft.GetConfiguration()
	if err := cf.Error(); err != nil {
		return &reply{Err: mapRaftErr(err, "")}
	}
	sid, saddr := raft.ServerID(id), raft.ServerAddress(addr)
	for _, srv := range cf.Configuration().Servers {
		switch {
		case srv.ID == sid:
			if srv.Address == saddr && (srv.Suffrage == raft.Voter) == voter {
				return &reply{Index: c.fsm.AppliedIndex()}
			}
			// Adding a known ID below updates its address or suffrage.
		case srv.Address == saddr:
			// A different, stale member still claims this address.
			if err := c.raft.RemoveServer(srv.ID, 0, c.cfg.ApplyTimeout).Error(); err != nil {
				return &reply{Err: mapRaftErr(err, "")}
			}
		}
	}
	var f raft.IndexFuture
	if voter {
		f = c.raft.AddVoter(sid, saddr, 0, c.cfg.ApplyTimeout)
	} else {
		f = c.raft.AddNonvoter(sid, saddr, 0, c.cfg.ApplyTimeout)
	}
	if err := f.Error(); err != nil {
		return &reply{Err: mapRaftErr(err, "")}
	}
	c.log.Info("node joined", "id", id, "addr", addr, "voter", voter)
	return &reply{Index: c.fsm.AppliedIndex()}
}

// leaderRemove removes a server from the cluster configuration. Removing an
// unknown server succeeds.
func (c *Cluster) leaderRemove(id string) *reply {
	cf := c.raft.GetConfiguration()
	if err := cf.Error(); err != nil {
		return &reply{Err: mapRaftErr(err, "")}
	}
	found := false
	for _, srv := range cf.Configuration().Servers {
		if string(srv.ID) == id {
			found = true
		}
	}
	if !found {
		return &reply{}
	}
	if err := c.raft.RemoveServer(raft.ServerID(id), 0, c.cfg.ApplyTimeout).Error(); err != nil {
		return &reply{Err: mapRaftErr(err, "")}
	}
	c.log.Info("node removed", "id", id)
	return &reply{}
}

// leaderTransfer hands leadership to the voter with the given ID, or to
// the most up to date voter when id is empty. Naming the current leader
// succeeds without doing anything.
func (c *Cluster) leaderTransfer(id string) *reply {
	var f raft.Future
	switch id {
	case "":
		f = c.raft.LeadershipTransfer()
	case c.cfg.NodeID:
		return &reply{}
	default:
		cf := c.raft.GetConfiguration()
		if err := cf.Error(); err != nil {
			return &reply{Err: mapRaftErr(err, "")}
		}
		var target *raft.Server
		for _, srv := range cf.Configuration().Servers {
			if string(srv.ID) == id {
				target = &srv
				break
			}
		}
		switch {
		case target == nil:
			return &reply{Err: command.Errorf(command.ErrInternal, "cannot make %q the leader: it is not a member of the cluster", id)}
		case target.Suffrage != raft.Voter:
			return &reply{Err: command.Errorf(command.ErrInternal, "cannot make %q the leader: it is not a voter", id)}
		}
		f = c.raft.LeadershipTransferToServer(target.ID, target.Address)
	}
	if err := f.Error(); err != nil {
		if errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrRaftShutdown) {
			return &reply{Err: mapRaftErr(err, "")}
		}
		return &reply{Err: command.Errorf(command.ErrInternal, "leadership was not transferred: %v", err)}
	}
	c.log.Info("leadership transferred", "to", id)
	return &reply{}
}

// TransferLeadership makes the voter with the given ID the leader, or the
// most up to date voter other than the current leader when id is empty.
// It can be called on any node and returns once the current leader has
// handed over; the other nodes learn of the new leader moments later.
// Writes are held back briefly during the handover and interactive
// transactions open on the old leader are rolled back.
func (c *Cluster) TransferLeadership(ctx context.Context, id string) error {
	// Repeating a transfer to a named node is harmless; repeating one to
	// "any other node" would move leadership a second time.
	_, err := c.route(ctx, &request{Op: opTransfer, ID: id}, id != "")
	if command.IsKind(err, command.ErrResultUnknown) {
		return command.Errorf(command.ErrResultUnknown,
			"connection to the leader failed during the handover; leadership may or may not have moved")
	}
	return err
}

// Members lists the servers of the cluster as known to this node.
func (c *Cluster) Members() ([]Member, error) {
	cf := c.raft.GetConfiguration()
	if err := cf.Error(); err != nil {
		return nil, mapRaftErr(err, "")
	}
	leaderID, _ := c.Leader()
	servers := cf.Configuration().Servers
	out := make([]Member, 0, len(servers))
	for _, srv := range servers {
		out = append(out, Member{
			ID:      string(srv.ID),
			Addr:    string(srv.Address),
			Voter:   srv.Suffrage == raft.Voter,
			Leader:  leaderID != "" && string(srv.ID) == leaderID,
			Current: string(srv.ID) == c.cfg.NodeID,
		})
	}
	return out, nil
}

// Remove evicts a server from the cluster, for example one that failed
// permanently. It can be called on any node.
func (c *Cluster) Remove(ctx context.Context, id string) error {
	_, err := c.route(ctx, &request{Op: opRemove, ID: id}, true)
	return err
}

// Leave removes this node from the cluster and shuts it down. The node is
// shut down even when the removal fails; the error is returned in that
// case. The last remaining node just shuts down.
func (c *Cluster) Leave(ctx context.Context) error {
	if c.closed.Load() {
		return nil
	}
	var leaveErr error
	members, err := c.Members()
	if err == nil && len(members) > 1 {
		if c.IsLeader() {
			// Hand leadership over first so the cluster does not have to
			// wait for an election timeout.
			if err := c.raft.LeadershipTransfer().Error(); err != nil {
				c.log.Warn("leadership transfer failed before leaving", "error", err)
			}
		}
		leaveErr = c.Remove(ctx, c.cfg.NodeID)
	}
	return errors.Join(leaveErr, c.Close())
}
