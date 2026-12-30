package msql

import (
	"database/sql"
	"errors"
	"fmt"

	"github.com/tpyle/msql/internal/command"
)

// Errors returned by the driver. Use errors.Is to test for them.
var (
	// ErrNoLeader means the cluster had no reachable leader for the
	// duration of the operation, typically because a majority of the voting
	// nodes is down or partitioned away. Nothing was written.
	ErrNoLeader = errors.New("msql: no leader available")
	// ErrLeadershipLost means a transaction was rolled back before it was
	// committed because the leader changed or became unreachable. Nothing
	// was written and the transaction can be retried from the start.
	ErrLeadershipLost = errors.New("msql: leadership lost, transaction rolled back")
	// ErrResultUnknown means the connection to the leader, or leadership
	// itself, was lost while a write or commit was in flight. The write may
	// or may not have been applied; the application has to check before
	// retrying a write that is not idempotent.
	ErrResultUnknown = errors.New("msql: result of write unknown")
	// ErrNondeterministic means a write used a construct that evaluates
	// differently on each node, such as random() or the current time. Pass
	// such values as statement parameters instead.
	ErrNondeterministic = errors.New("msql: statement is not deterministic")
	// ErrUnsupported means a write cannot be replicated, for example
	// transaction control statements, PRAGMA, ATTACH or temporary tables.
	ErrUnsupported = errors.New("msql: statement is not supported")
	// ErrTxTimeout means a transaction stayed open longer than the limit
	// set with WithTxTimeout and was rolled back.
	ErrTxTimeout = errors.New("msql: transaction timed out")
	// ErrTimeout means an operation did not complete in time, for example
	// while waiting for a running transaction to finish.
	ErrTimeout = errors.New("msql: operation timed out")
	// ErrStale means a read was refused because the node has been out of
	// contact with the leader for longer than the bound set with
	// WithMaxStaleness or WithStaleness, and the leader could not answer
	// in its place. Reading with a larger bound, or none, still works.
	ErrStale = errors.New("msql: local data is too old")
	// ErrClosed means the node has been shut down.
	ErrClosed = errors.New("msql: node is closed")
)

// SQLError is an error reported by the SQL engine, such as a syntax error
// or a constraint violation.
type SQLError struct {
	// Code is the SQLite extended result code, or zero when unavailable.
	// The primary result code is Code & 0xff.
	Code int
	// Message describes the error.
	Message string
}

// Error implements the error interface.
func (e *SQLError) Error() string { return e.Message }

// SQLite primary result codes useful with SQLError.Code & 0xff.
const (
	// CodeConstraint is the primary result code of constraint violations.
	CodeConstraint = 19
)

// convertErr translates internal errors into the package's public errors.
func convertErr(err error) error {
	if err == nil {
		return nil
	}
	var ce *command.Error
	if !errors.As(err, &ce) {
		return err
	}
	wrap := func(sentinel error) error { return fmt.Errorf("%w: %s", sentinel, ce.Msg) }
	switch ce.Kind {
	case command.ErrSQL:
		return &SQLError{Code: ce.Code, Message: ce.Msg}
	case command.ErrNoLeader, command.ErrNotLeader:
		return wrap(ErrNoLeader)
	case command.ErrNondeterministic:
		return wrap(ErrNondeterministic)
	case command.ErrUnsupported:
		return wrap(ErrUnsupported)
	case command.ErrLeadershipLost:
		return wrap(ErrLeadershipLost)
	case command.ErrResultUnknown:
		return wrap(ErrResultUnknown)
	case command.ErrTxTimeout:
		return wrap(ErrTxTimeout)
	case command.ErrTxDone:
		return wrap(sql.ErrTxDone)
	case command.ErrClosed:
		return wrap(ErrClosed)
	case command.ErrTimeout:
		return wrap(ErrTimeout)
	case command.ErrStale:
		return wrap(ErrStale)
	default:
		return errors.New("msql: " + ce.Msg)
	}
}
