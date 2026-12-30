package msql

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/tpyle/msql/internal/command"
)

func TestConvertErrStale(t *testing.T) {
	err := convertErr(command.Errorf(command.ErrStale, "too old"))
	if !errors.Is(err, ErrStale) || !strings.Contains(err.Error(), "too old") {
		t.Fatalf("got %v", err)
	}
}

func TestNodeTransferLeadership(t *testing.T) {
	nodes := openCluster(t, 3)
	ctx := testCtx(t)
	target := follower(t, nodes)
	if err := nodes[0].TransferLeadership(ctx, target.ID()); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for !target.IsLeader() {
		if time.Now().After(deadline) {
			t.Fatal("the named node did not become leader")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := nodes[0].TransferLeadership(ctx, "nobody"); err == nil || !strings.Contains(err.Error(), "not a member") {
		t.Fatalf("got %v", err)
	}
}

// TestRecoverPromotesReplica loses the only voter and continues on the
// replica, using the public API the way an operator would.
func TestRecoverPromotesReplica(t *testing.T) {
	disk := func(id, dir, addr string, extra ...Option) []Option {
		return append([]Option{
			WithNodeID(id), WithDataDir(dir), WithBindAddr(addr), WithLogger(quiet),
			WithHeartbeatTimeout(150 * time.Millisecond), WithElectionTimeout(150 * time.Millisecond),
		}, extra...)
	}
	voterAddr, replicaAddr, replicaDir := freePort(t), freePort(t), t.TempDir()
	voter := open(t, disk("voter", t.TempDir(), voterAddr, WithBootstrap(), WithSharedSecret("old"))...)
	ctx := testCtx(t)
	if err := voter.WaitForLeader(ctx); err != nil {
		t.Fatal(err)
	}
	replicaOpts := disk("replica", replicaDir, replicaAddr, WithJoin(voterAddr), WithNonVoter(), WithSharedSecret("old"))
	replica := open(t, replicaOpts...)
	if _, err := voter.DB().ExecContext(ctx, "CREATE TABLE t(id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	for i := range 10 {
		if _, err := replica.DB().ExecContext(ctx, "INSERT INTO t VALUES(?)", i); err != nil {
			t.Fatal(err)
		}
	}
	var n int
	if err := replica.DB().QueryRowContext(ctx, "SELECT count(*) FROM t").Scan(&n); err != nil || n != 10 {
		t.Fatalf("got %d, %v", n, err)
	}
	before := replica.ClusterID()
	if before == "" || before != voter.ClusterID() {
		t.Fatalf("members disagree on the cluster identity: %q and %q", before, voter.ClusterID())
	}
	if err := voter.Close(); err != nil {
		t.Fatal(err)
	}
	if err := replica.Close(); err != nil {
		t.Fatal(err)
	}

	if err := Recover(replicaOpts...); err != nil {
		t.Fatal(err)
	}
	promoted := open(t, disk("replica", replicaDir, replicaAddr, WithSharedSecret("old"))...)
	if err := promoted.WaitForLeader(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := promoted.DB().ExecContext(ctx, "INSERT INTO t VALUES(100)"); err != nil {
		t.Fatal(err)
	}
	if err := promoted.DB().QueryRowContext(ctx, "SELECT count(*) FROM t").Scan(&n); err != nil || n != 11 {
		t.Fatalf("got %d, %v", n, err)
	}
	members, err := promoted.Members()
	if err != nil || len(members) != 1 || !members[0].Voter || !members[0].Leader {
		t.Fatalf("members: %+v %v", members, err)
	}
	if id := promoted.ClusterID(); len(id) != 32 || id == before {
		t.Fatalf("the recovered node needs a new cluster identity, has %q (was %q)", id, before)
	}
}

func TestRecoverRejectsBadOptions(t *testing.T) {
	tests := map[string][]Option{
		"in-memory":           testOpts("n"),
		"data directory":      {WithNodeID("n")},
		"holds no node state": {WithNodeID("n"), WithDataDir(t.TempDir())},
	}
	for want, opts := range tests {
		err := Recover(opts...)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("got %v, want an error mentioning %q", err, want)
		}
		if err != nil && !strings.HasPrefix(err.Error(), "msql: ") {
			t.Errorf("error lacks the package prefix: %v", fmt.Sprint(err))
		}
	}
}
