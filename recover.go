package msql

import (
	"fmt"

	"github.com/tpyle/msql/internal/cluster"
)

// Recover repairs a cluster that has permanently lost the majority of its
// voting nodes and can therefore no longer elect a leader or accept
// writes. It turns one surviving node, voter or not, into a cluster of its
// own: the node keeps the data it has and, the next time it is opened, is
// the leader and only member. Other nodes then join it as usual, starting
// from empty data directories.
//
// Recover is called instead of Open, once, with the node's usual options
// and while the node is not running; it changes the data directory and
// returns. Afterwards the node is opened normally, without WithNonVoter.
// The bind address must have a fixed port.
//
// This is a last resort with consequences:
//
//   - Writes that had not reached the surviving node are lost, even though
//     their callers were told they succeeded. Pick the survivor that was
//     most up to date.
//   - Writes the node had received but that were never acknowledged take
//     effect.
//   - The lost nodes are not told. If they come back with their old data
//     they still form the old cluster, with different contents. The
//     recovered node gets a new cluster identity (see Node.ClusterID), so
//     the two cannot reach each other, but programs connected to the old
//     nodes would keep working with the old data. Erase their data before
//     reusing them; they then join the recovered cluster as new nodes.
//
// While a majority of voters is merely unreachable, waiting for it loses
// nothing and is the better choice.
func Recover(opts ...Option) error {
	_, cc, err := resolve(opts)
	if err != nil {
		return err
	}
	if err := cluster.Recover(cc); err != nil {
		return fmt.Errorf("msql: %w", convertErr(err))
	}
	return nil
}
