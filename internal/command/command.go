// Package command defines the data that travels through the Raft log and
// between nodes: statement batches, their results, buffered row sets and
// structured errors, together with their binary encoding.
package command

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"time"
)

// Kind identifies the dynamic type held by a Value.
type Kind uint8

// Value kinds. They mirror the set of types database/sql hands to a driver.
const (
	KindNull Kind = iota
	KindInt
	KindFloat
	KindBool
	KindBytes
	KindString
	KindTime
)

// Value is a tagged union able to carry any database/sql driver value.
type Value struct {
	Kind Kind
	I    int64
	F    float64
	B    []byte
	S    string
}

// ErrUnsupportedType is returned when a Go value cannot be carried in a Value.
var ErrUnsupportedType = errors.New("unsupported value type")

// ToValue converts a driver value (nil, int64, float64, bool, []byte, string
// or time.Time) into a Value.
func ToValue(v any) (Value, error) {
	switch x := v.(type) {
	case nil:
		return Value{Kind: KindNull}, nil
	case int64:
		return Value{Kind: KindInt, I: x}, nil
	case float64:
		return Value{Kind: KindFloat, F: x}, nil
	case bool:
		if x {
			return Value{Kind: KindBool, I: 1}, nil
		}
		return Value{Kind: KindBool}, nil
	case []byte:
		if x == nil {
			return Value{Kind: KindNull}, nil
		}
		return Value{Kind: KindBytes, B: append([]byte{}, x...)}, nil
	case string:
		return Value{Kind: KindString, S: x}, nil
	case time.Time:
		return Value{Kind: KindTime, S: x.Format(time.RFC3339Nano)}, nil
	default:
		return Value{}, fmt.Errorf("%w: %T", ErrUnsupportedType, v)
	}
}

// Any converts the Value back into a driver value.
func (v Value) Any() any {
	switch v.Kind {
	case KindInt:
		return v.I
	case KindFloat:
		return v.F
	case KindBool:
		return v.I != 0
	case KindBytes:
		if v.B == nil {
			return []byte{}
		}
		return v.B
	case KindString:
		return v.S
	case KindTime:
		t, err := time.Parse(time.RFC3339Nano, v.S)
		if err != nil {
			return v.S
		}
		return t
	default:
		return nil
	}
}

// Arg is one bound statement parameter. Name is empty for positional
// parameters.
type Arg struct {
	Name  string
	Value Value
}

// Statement is a single SQL string with its bound parameters.
type Statement struct {
	SQL  string
	Args []Arg
	// Query requests that the rows produced by the statement are returned.
	Query bool
}

// Batch is a list of statements that are applied atomically: either every
// statement takes effect or none does.
type Batch struct {
	Statements []Statement
}

// Result reports the effect of a statement that does not return rows.
type Result struct {
	LastInsertID int64
	RowsAffected int64
}

// Rows is a fully buffered result set.
type Rows struct {
	Columns   []string
	DeclTypes []string
	Data      [][]Value
}

// StatementResult is the outcome of one statement of a Batch. Rows is set
// only when the statement was flagged as a query.
type StatementResult struct {
	Result Result
	Rows   *Rows
}

// Response is the outcome of applying a Batch.
type Response struct {
	Results []StatementResult
	// Err is set when the batch failed and was rolled back.
	Err *Error
	// Index is the Raft log index at which the batch was applied.
	Index uint64
}

// ErrKind classifies an Error.
type ErrKind uint8

// Error kinds.
const (
	// ErrInternal is an unexpected failure.
	ErrInternal ErrKind = iota
	// ErrSQL is an error reported by the SQL engine.
	ErrSQL
	// ErrNotLeader means the contacted node is not the leader.
	ErrNotLeader
	// ErrNoLeader means the cluster currently has no leader.
	ErrNoLeader
	// ErrNondeterministic means a write used a non-deterministic construct.
	ErrNondeterministic
	// ErrUnsupported means the statement cannot be replicated.
	ErrUnsupported
	// ErrLeadershipLost means a transaction was aborted before commit.
	ErrLeadershipLost
	// ErrResultUnknown means a write may or may not have been applied.
	ErrResultUnknown
	// ErrTxTimeout means a transaction exceeded its time limit.
	ErrTxTimeout
	// ErrTxDone means the transaction has already finished.
	ErrTxDone
	// ErrAuth means the peer failed authentication.
	ErrAuth
	// ErrClosed means the node is shut down.
	ErrClosed
	// ErrTimeout means the operation did not finish in time.
	ErrTimeout
)

// Error is a structured error that survives being sent between nodes.
type Error struct {
	Kind ErrKind
	// Code is the engine specific error code for ErrSQL errors.
	Code int
	Msg  string
	// Leader is the address of the current leader for ErrNotLeader errors,
	// when known.
	Leader string
}

// Error implements the error interface.
func (e *Error) Error() string { return e.Msg }

// Errorf builds an Error of the given kind.
func Errorf(kind ErrKind, format string, args ...any) *Error {
	return &Error{Kind: kind, Msg: fmt.Sprintf(format, args...)}
}

// AsError converts any error into an *Error, wrapping unknown errors as
// ErrInternal. It returns nil for a nil error.
func AsError(err error) *Error {
	if err == nil {
		return nil
	}
	var ce *Error
	if errors.As(err, &ce) {
		return ce
	}
	return &Error{Kind: ErrInternal, Msg: err.Error()}
}

// IsKind reports whether err is an *Error of the given kind.
func IsKind(err error, kind ErrKind) bool {
	var ce *Error
	return errors.As(err, &ce) && ce.Kind == kind
}

// batchVersion prefixes every encoded Batch so the format can evolve.
const batchVersion byte = 1

// EncodeBatch serializes a Batch for storage in the Raft log.
func EncodeBatch(b *Batch) ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte(batchVersion)
	if err := gob.NewEncoder(&buf).Encode(b); err != nil {
		return nil, fmt.Errorf("encode batch: %w", err)
	}
	return buf.Bytes(), nil
}

// DecodeBatch parses the output of EncodeBatch.
func DecodeBatch(data []byte) (*Batch, error) {
	if len(data) == 0 {
		return nil, errors.New("decode batch: empty input")
	}
	if data[0] != batchVersion {
		return nil, fmt.Errorf("decode batch: unknown version %d", data[0])
	}
	var b Batch
	if err := gob.NewDecoder(bytes.NewReader(data[1:])).Decode(&b); err != nil {
		return nil, fmt.Errorf("decode batch: %w", err)
	}
	return &b, nil
}
