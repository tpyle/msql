package cluster

import (
	"fmt"
	"strings"
	"testing"
	"time"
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
