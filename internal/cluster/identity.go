package cluster

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/tpyle/msql/internal/command"
	"github.com/tpyle/msql/internal/transport"
)

// clusterIDFile is the file below the data directory that holds the
// identity of the cluster the node belongs to.
const clusterIDFile = "cluster-id"

// loadClusterID reads the cluster identity stored in dir. A missing file
// is not an error: the node then knows of no identity.
func loadClusterID(dir string) (transport.ClusterID, error) {
	data, err := os.ReadFile(filepath.Join(dir, clusterIDFile))
	if errors.Is(err, os.ErrNotExist) {
		return transport.ClusterID{}, nil
	}
	if err != nil {
		return transport.ClusterID{}, fmt.Errorf("cluster: read cluster identity: %w", err)
	}
	id, err := transport.ParseClusterID(strings.TrimSpace(string(data)))
	if err != nil {
		return id, fmt.Errorf("cluster: %s is damaged: %w", filepath.Join(dir, clusterIDFile), err)
	}
	return id, nil
}

// storeClusterID replaces the cluster identity stored in dir. An unset
// identity removes the file.
func storeClusterID(dir string, id transport.ClusterID) error {
	path := filepath.Join(dir, clusterIDFile)
	if id.IsZero() {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("cluster: clear cluster identity: %w", err)
		}
		return nil
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("cluster: store cluster identity: %w", err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(id.String()+"\n"), 0o600); err != nil {
		return fmt.Errorf("cluster: store cluster identity: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("cluster: store cluster identity: %w", err)
	}
	return nil
}

// ClusterID returns the identity of the cluster this node belongs to, in
// hexadecimal. It is empty for a cluster that was created before clusters
// had an identity and has not been recovered since.
//
// The identity is created when a cluster is bootstrapped and replaced when
// a node is recovered into a cluster of its own. Nodes with different
// identities refuse to talk to each other, and a node with state of its
// own is never replicated to by a cluster whose identity it does not
// share. That is what keeps the former members of a recovered cluster,
// which still list the recovered node under its address, from drawing it
// back in.
func (c *Cluster) ClusterID() string { return c.trans.ClusterID().String() }

// setClusterID makes id the node's cluster identity, on disk and for the
// connections it makes from now on.
func (c *Cluster) setClusterID(id transport.ClusterID) error {
	if !c.cfg.InMemory {
		if err := storeClusterID(c.baseDir, id); err != nil {
			return err
		}
	}
	c.trans.SetClusterID(id)
	return nil
}

// initClusterID settles the node's cluster identity at startup. A node
// with state keeps the identity stored next to it. A node without state
// is not a member of anything: it starts a new cluster under a new
// identity when it bootstraps, and otherwise has none until it joins.
func (c *Cluster) initClusterID() error {
	var id transport.ClusterID
	var err error
	switch {
	case c.hasState:
		if id, err = loadClusterID(c.baseDir); err != nil {
			return err
		}
		c.trans.SetClusterID(id)
		return nil
	case c.cfg.Bootstrap:
		if id, err = transport.NewClusterID(); err != nil {
			return fmt.Errorf("cluster: create cluster identity: %w", err)
		}
	}
	return c.setClusterID(id)
}

var errWrongCluster = command.Errorf(command.ErrWrongCluster, "the node belongs to a different cluster")

// adoptClusterID asks the node at addr for the identity of its cluster and
// takes it over. Only a node without state does this, before it joins:
// it has nothing that could be mixed up with another cluster's data, and
// it needs the identity before the leader starts replicating to it.
func (c *Cluster) adoptClusterID(ctx context.Context, addr string) error {
	// Ask without an identity, in case one was adopted from an earlier
	// address that turned out not to be joinable.
	c.trans.SetClusterID(transport.ClusterID{})
	rep, _, err := c.callAddr(ctx, addr, &request{Op: opIdentify})
	if err != nil {
		return err
	}
	if rep.Err != nil {
		return rep.Err
	}
	id, err := transport.ParseClusterID(rep.ClusterID)
	if err != nil {
		return err
	}
	return c.setClusterID(id)
}
