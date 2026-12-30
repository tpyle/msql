package cluster

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tpyle/msql/internal/command"
	"github.com/tpyle/msql/internal/transport"
)

func TestClusterIDFile(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "sub")
	if id, err := loadClusterID(dir); err != nil || !id.IsZero() {
		t.Fatalf("a missing file means no identity: %q, %v", id, err)
	}
	id, err := transport.NewClusterID()
	if err != nil {
		t.Fatal(err)
	}
	if err := storeClusterID(dir, id); err != nil {
		t.Fatal(err)
	}
	if got, err := loadClusterID(dir); err != nil || got != id {
		t.Fatalf("got %q, %v", got, err)
	}
	other, _ := transport.NewClusterID()
	if err := storeClusterID(dir, other); err != nil {
		t.Fatal(err)
	}
	if got, _ := loadClusterID(dir); got != other {
		t.Fatalf("the identity was not replaced: %q", got)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 1 {
		t.Fatalf("leftover files: %v", entries)
	}
	if err := os.WriteFile(filepath.Join(dir, clusterIDFile), []byte("not an id"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadClusterID(dir); err == nil || !strings.Contains(err.Error(), "damaged") {
		t.Fatalf("got %v", err)
	}
	// Clearing removes the file, and clearing twice is fine.
	for range 2 {
		if err := storeClusterID(dir, transport.ClusterID{}); err != nil {
			t.Fatal(err)
		}
	}
	if id, err := loadClusterID(dir); err != nil || !id.IsZero() {
		t.Fatalf("got %q, %v", id, err)
	}
}

// TestClusterIdentity checks that a cluster gets an identity when it is
// bootstrapped, that joining nodes take it over, and that it survives a
// restart.
func TestClusterIdentity(t *testing.T) {
	dirs := []string{t.TempDir(), t.TempDir()}
	addrs := []string{freeAddr(t), freeAddr(t)}
	cfg := func(i int) Config {
		c := testConfig([]string{"a", "b"}[i])
		c.InMemory = false
		c.DataDir = dirs[i]
		c.BindAddr = addrs[i]
		if i == 0 {
			c.Bootstrap = true
		} else {
			c.Join = []string{addrs[0]}
		}
		return c
	}
	a := start(t, cfg(0))
	if err := a.WaitForLeader(ctxT(t)); err != nil {
		t.Fatal(err)
	}
	id := a.ClusterID()
	if len(id) != 32 {
		t.Fatalf("identity %q", id)
	}
	b := start(t, cfg(1))
	if b.ClusterID() != id {
		t.Fatalf("the joining node has identity %q, want %q", b.ClusterID(), id)
	}
	for _, dir := range dirs {
		if got := replicaID(t, dir); got != id {
			t.Fatalf("stored identity %q, want %q", got, id)
		}
	}
	// A node kept in memory takes the identity as well.
	mem := testConfig("mem")
	mem.Join = []string{addrs[0]}
	if m := start(t, mem); m.ClusterID() != id {
		t.Fatalf("got %q", m.ClusterID())
	}
	exec(t, b, "CREATE TABLE t(id INTEGER PRIMARY KEY)")

	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	b2 := start(t, cfg(1))
	if b2.ClusterID() != id {
		t.Fatalf("after a restart the node has identity %q, want %q", b2.ClusterID(), id)
	}
	exec(t, b2, "INSERT INTO t VALUES(1)")

	// Every node answers for its cluster, the leader only accepts a node
	// that presents the same identity.
	follower := followerOf(t, []*Cluster{a, b2})
	if rep := follower.serve(context.Background(), &request{Op: opIdentify}); rep.Err != nil || rep.ClusterID != id {
		t.Fatalf("got %+v", rep)
	}
	leader := leaderOf(t, []*Cluster{a, b2})
	for _, claimed := range []string{"", strings.Repeat("ab", 16)} {
		rep := leader.serve(context.Background(), &request{Op: opJoin, ID: "x", Addr: "127.0.0.1:1", Voter: true, ClusterID: claimed})
		if !command.IsKind(rep.Err, command.ErrWrongCluster) {
			t.Fatalf("join claiming %q: got %+v", claimed, rep.Err)
		}
	}
	if members, _ := leader.Members(); len(members) != 3 {
		t.Fatalf("members: %+v", members)
	}

	// Two clusters bootstrapped separately differ.
	other := testConfig("other")
	other.Bootstrap = true
	if o := start(t, other); o.ClusterID() == id || o.ClusterID() == "" {
		t.Fatalf("got %q", o.ClusterID())
	}
}

// TestJoinAdoptsReachableCluster checks that a new node given addresses of
// two clusters joins the one that answers and ends up with its identity,
// whatever it learned from the other on the way.
func TestJoinAdoptsReachableCluster(t *testing.T) {
	first := startCluster(t, 1)[0]
	second := testConfig("second")
	second.Bootstrap = true
	s := start(t, second)
	if err := s.WaitForLeader(ctxT(t)); err != nil {
		t.Fatal(err)
	}
	// The first cluster is gone by the time the node joins.
	addr := first.Addr()
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := testConfig("new")
	cfg.Join = []string{addr, s.Addr()}
	n := start(t, cfg)
	if n.ClusterID() != s.ClusterID() {
		t.Fatalf("got %q, want %q", n.ClusterID(), s.ClusterID())
	}
}
