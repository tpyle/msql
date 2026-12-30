package cluster

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tpyle/msql/internal/command"
)

// TestRecover loses every voter of a cluster and rebuilds it from the
// non-voting replica.
func TestRecover(t *testing.T) {
	dirs := make([]string, 4)
	addrs := make([]string, 4)
	for i := range dirs {
		dirs[i], addrs[i] = t.TempDir(), freeAddr(t)
	}
	cfg := func(i int) Config {
		c := testConfig(fmt.Sprintf("d%d", i))
		c.InMemory = false
		c.DataDir = dirs[i]
		c.BindAddr = addrs[i]
		c.SnapshotThreshold = 16
		c.SnapshotInterval = 50 * time.Millisecond
		c.TrailingLogs = 4
		switch i {
		case 0:
			c.Bootstrap = true
		case 3:
			c.NonVoter = true
			fallthrough
		default:
			c.Join = []string{addrs[0]}
		}
		return c
	}
	voters := make([]*Cluster, 3)
	for i := range voters {
		voters[i] = start(t, cfg(i))
		if i == 0 {
			if err := voters[0].WaitForLeader(ctxT(t)); err != nil {
				t.Fatal(err)
			}
		}
	}
	replica := start(t, cfg(3))
	exec(t, voters[0], "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
	for i := 0; i < 40; i++ {
		exec(t, voters[i%3], "INSERT INTO t(v) VALUES(?)", "x")
	}
	// Let a snapshot happen, then add a tail that lives only in the log.
	time.Sleep(300 * time.Millisecond)
	for i := 0; i < 3; i++ {
		exec(t, voters[0], "INSERT INTO t(v) VALUES('tail')")
	}
	eventually(t, "the replica to catch up", func() bool { return count(t, replica, "t") == 43 })

	// A running node holds its log; recovery must refuse, not corrupt it.
	if err := Recover(cfg(3)); err == nil || !strings.Contains(err.Error(), "still running") {
		t.Fatalf("recovering a running node: got %v", err)
	}
	for _, v := range voters {
		if err := v.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := replica.Close(); err != nil {
		t.Fatal(err)
	}

	if err := Recover(cfg(3)); err != nil {
		t.Fatal(err)
	}
	// The node comes back with the options of a promoted replica: no
	// longer a non-voter, nobody to join.
	promoted := cfg(3)
	promoted.NonVoter = false
	promoted.Join = nil
	promoted.Secret = []byte("new-secret")
	r := start(t, promoted)
	if err := r.WaitForLeader(ctxT(t)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the recovered node to lead", r.IsLeader)
	if got := count(t, r, "t"); got != 43 {
		t.Fatalf("recovered node has %d rows", got)
	}
	members, err := r.Members()
	if err != nil || len(members) != 1 || !members[0].Voter || members[0].ID != "d3" || members[0].Addr != addrs[3] {
		t.Fatalf("members: %+v %v", members, err)
	}
	exec(t, r, "INSERT INTO t(v) VALUES('after')")

	fresh := testConfig("fresh")
	fresh.Join = []string{r.Addr()}
	fresh.Secret = promoted.Secret
	f := start(t, fresh)
	exec(t, f, "INSERT INTO t(v) VALUES('joined')")
	if got := query(t, f, true, "SELECT count(*) FROM t")[0][0].(int64); got != 45 {
		t.Fatalf("got %d", got)
	}

	// The recovered state survives another restart, and recovering twice
	// is harmless.
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if err := Recover(promoted); err != nil {
		t.Fatal(err)
	}
	r2 := start(t, promoted)
	eventually(t, "the node to lead again", r2.IsLeader)
	if got := count(t, r2, "t"); got != 45 {
		t.Fatalf("got %d rows after the second recovery", got)
	}
}

func TestRecoverErrors(t *testing.T) {
	base := func() Config {
		c := testConfig("n")
		c.InMemory = false
		c.DataDir = t.TempDir()
		c.BindAddr = "127.0.0.1:7000"
		return c
	}
	tests := []struct {
		name   string
		mutate func(*Config)
		want   string
	}{
		{"in memory", func(c *Config) { c.InMemory = true }, "in-memory"},
		{"no node id", func(c *Config) { c.NodeID = "" }, "node ID"},
		{"no data dir", func(c *Config) { c.DataDir = "" }, "data directory"},
		{"empty data dir", func(*Config) {}, "holds no node state"},
		{"no fixed port", func(c *Config) { c.BindAddr = "127.0.0.1:0" }, "fixed port"},
		{"bad bind address", func(c *Config) { c.BindAddr = "nonsense" }, "bind address"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base()
			tc.mutate(&cfg)
			err := Recover(cfg)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want an error mentioning %q", err, tc.want)
			}
		})
	}
}

// TestRecoveredNodeIgnoresFormerMembers checks that the members a cluster
// was recovered from cannot draw the recovered node back in when they
// return with their old data. They still list it as a member under the
// same address, so their leader contacts it without being asked.
//
// The legacy case is a cluster created before clusters had an identity:
// none of its nodes has one until the replica is recovered.
func TestRecoveredNodeIgnoresFormerMembers(t *testing.T) {
	t.Run("identified", func(t *testing.T) { recoveredNodeIgnoresFormerMembers(t, false) })
	t.Run("legacy", func(t *testing.T) { recoveredNodeIgnoresFormerMembers(t, true) })
}

func recoveredNodeIgnoresFormerMembers(t *testing.T, legacy bool) {
	dirs := make([]string, 4)
	addrs := make([]string, 4)
	for i := range dirs {
		dirs[i], addrs[i] = t.TempDir(), freeAddr(t)
	}
	cfg := func(i int) Config {
		c := testConfig(fmt.Sprintf("d%d", i))
		c.InMemory = false
		c.DataDir = dirs[i]
		c.BindAddr = addrs[i]
		switch i {
		case 0:
			c.Bootstrap = true
		case 3:
			c.NonVoter = true
			fallthrough
		default:
			c.Join = []string{addrs[0]}
		}
		return c
	}
	voters := make([]*Cluster, 3)
	for i := range voters {
		voters[i] = start(t, cfg(i))
		if i == 0 {
			if err := voters[0].WaitForLeader(ctxT(t)); err != nil {
				t.Fatal(err)
			}
		}
	}
	replica := start(t, cfg(3))
	exec(t, voters[0], "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
	for i := 0; i < 10; i++ {
		exec(t, voters[0], "INSERT INTO t(v) VALUES('shared')")
	}
	eventually(t, "the replica to catch up", func() bool { return count(t, replica, "t") == 10 })
	for _, n := range append(voters, replica) {
		if err := n.Close(); err != nil {
			t.Fatal(err)
		}
	}

	before := replicaID(t, dirs[3])
	if legacy {
		for _, dir := range dirs {
			if err := os.Remove(filepath.Join(dir, clusterIDFile)); err != nil {
				t.Fatal(err)
			}
		}
		before = ""
	} else if before == "" {
		t.Fatal("the replica has no cluster identity")
	}

	// The voters are taken for lost and the replica continues alone.
	if err := Recover(cfg(3)); err != nil {
		t.Fatal(err)
	}
	promoted := cfg(3)
	promoted.NonVoter = false
	promoted.Join = nil
	r := start(t, promoted)
	eventually(t, "the recovered node to lead", r.IsLeader)
	exec(t, r, "INSERT INTO t(v) VALUES('new')")
	if id := r.ClusterID(); id == "" || id == before {
		t.Fatalf("the recovered node needs a new identity, has %q (was %q)", id, before)
	}

	// The voters were not lost after all and return with their old data
	// and the same secret.
	back := make([]*Cluster, 3)
	var wg sync.WaitGroup
	for i := range back {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := New(cfg(i))
			if err != nil {
				t.Error(err)
				return
			}
			back[i] = c
		}()
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	for _, n := range back {
		t.Cleanup(func() { _ = n.Close() })
	}
	old := leaderOf(t, back)
	exec(t, old, "INSERT INTO t(v) VALUES('old')")
	// Give the old leader ample time to reach the recovered node.
	time.Sleep(2 * time.Second)

	values := func(c *Cluster) string {
		var out []string
		for _, row := range query(t, c, false, "SELECT v, count(*) FROM t GROUP BY v ORDER BY v") {
			out = append(out, fmt.Sprintf("%v=%v", row[0], row[1]))
		}
		return strings.Join(out, " ")
	}
	if !r.IsLeader() {
		id, _ := r.Leader()
		t.Errorf("the recovered node no longer leads its cluster; it follows %q", id)
	}
	if got := values(r); got != "new=1 shared=10" {
		t.Errorf("recovered node holds %q", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := r.Execute(ctx, &command.Batch{Statements: []command.Statement{stmt("INSERT INTO t(v) VALUES('new')")}}); err != nil {
		t.Errorf("the recovered node cannot write: %v", err)
	}
	if got := values(old); got != "old=1 shared=10" {
		t.Errorf("former cluster holds %q", got)
	}
	members, err := r.Members()
	if err != nil || len(members) != 1 {
		t.Errorf("members of the recovered cluster: %+v %v", members, err)
	}
	for _, n := range back {
		if got := n.ClusterID(); got != before {
			t.Errorf("former member %s has identity %q, want %q", n.ID(), got, before)
		}
	}

	// A former member that is told to join the recovered cluster while it
	// still has its old data is turned away, at once.
	if err := back[2].Close(); err != nil {
		t.Fatal(err)
	}
	stray := cfg(2)
	stray.Join = []string{addrs[3]}
	began := time.Now()
	c2 := start(t, stray) // resumes its old membership; the join runs in the background
	_, err = c2.join(ctxT(t))
	if !command.IsKind(err, command.ErrWrongCluster) {
		t.Errorf("joining with data of another cluster: got %v", err)
	}
	if d := time.Since(began); d > 5*time.Second {
		t.Errorf("being turned away took %s", d)
	}
	if members, err := r.Members(); err != nil || len(members) != 1 {
		t.Errorf("members of the recovered cluster: %+v %v", members, err)
	}
	if err := c2.Close(); err != nil {
		t.Fatal(err)
	}

	// With its data erased it joins as a new node and takes the identity
	// of the recovered cluster.
	if err := os.RemoveAll(dirs[2]); err != nil {
		t.Fatal(err)
	}
	joined := start(t, stray)
	if got := joined.ClusterID(); got != r.ClusterID() {
		t.Errorf("the new member has identity %q, want %q", got, r.ClusterID())
	}
	if got := values(joined); got != "new=2 shared=10" {
		eventually(t, "the new member to catch up", func() bool { return values(joined) == "new=2 shared=10" })
	}
	if members, err := r.Members(); err != nil || len(members) != 2 {
		t.Errorf("members of the recovered cluster: %+v %v", members, err)
	}
}

func replicaID(t *testing.T, dir string) string {
	t.Helper()
	id, err := loadClusterID(dir)
	if err != nil {
		t.Fatal(err)
	}
	return id.String()
}
