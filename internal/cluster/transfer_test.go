package cluster

import (
	"strings"
	"testing"

	"github.com/tpyle/msql/internal/command"
)

func TestTransferLeadership(t *testing.T) {
	nodes := startCluster(t, 3)
	replica := replicaOf(t, nodes)
	exec(t, nodes[0], "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	ctx := ctxT(t)

	// To a named voter, asked for on a node that is neither the old nor
	// necessarily the new leader.
	old := leaderOf(t, nodes)
	target := followerOf(t, nodes)
	if err := replica.TransferLeadership(ctx, target.ID()); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the named node to lead", target.IsLeader)
	if old.IsLeader() {
		t.Fatal("the old leader still leads")
	}
	exec(t, old, "INSERT INTO t VALUES(1)")

	// Naming the leader changes nothing.
	if err := old.TransferLeadership(ctx, target.ID()); err != nil {
		t.Fatal(err)
	}
	if !target.IsLeader() {
		t.Fatal("leadership moved away from the named node")
	}

	// To whichever voter is most current.
	if err := target.TransferLeadership(ctx, ""); err != nil {
		t.Fatal(err)
	}
	eventually(t, "another node to lead", func() bool {
		l := leaderOf(t, nodes)
		return l != target
	})
	exec(t, target, "INSERT INTO t VALUES(2)")
	if got := query(t, replica, true, "SELECT count(*) FROM t")[0][0].(int64); got != 2 {
		t.Fatalf("got %d", got)
	}

	for id, want := range map[string]string{"replica": "not a voter", "nobody": "not a member"} {
		err := nodes[0].TransferLeadership(ctx, id)
		if !command.IsKind(err, command.ErrInternal) || !strings.Contains(err.Error(), want) {
			t.Fatalf("transfer to %s: got %v", id, err)
		}
	}
}

func TestTransferLeadershipAlone(t *testing.T) {
	nodes := startCluster(t, 1)
	if err := nodes[0].TransferLeadership(ctxT(t), ""); err == nil {
		t.Fatal("a single node has nobody to hand over to")
	}
	if err := nodes[0].TransferLeadership(ctxT(t), nodes[0].ID()); err != nil {
		t.Fatal(err)
	}
	exec(t, nodes[0], "CREATE TABLE t(id INTEGER PRIMARY KEY)")
}
