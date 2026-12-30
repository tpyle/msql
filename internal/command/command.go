// Package command defines the data that travels through the Raft log and
// between nodes: statement batches, their results, buffered row sets and
// structured errors, together with their binary encoding.
package command

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"math"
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
	// ErrStale means the node has been out of contact with the leader for
	// longer than the caller allows.
	ErrStale
	// ErrWrongCluster means the node or its peer belongs to a different
	// cluster.
	ErrWrongCluster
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

// Every encoded Batch starts with a version byte so the format can evolve.
const (
	// batchVersionGob is the format written by early versions: the version
	// byte followed by the gob encoding of the Batch. It is still read, so
	// that Raft logs written by those versions can be replayed.
	batchVersionGob byte = 1
	// batchVersionBinary is the current format, described at EncodeBatch.
	batchVersionBinary byte = 2
)

// EncodeBatch serializes a Batch for storage in the Raft log.
//
// The format is the version byte followed by:
//
//	uvarint                 number of statements
//	per statement:
//	  uvarint + bytes       SQL
//	  byte                  1 when the statement is a query, else 0
//	  uvarint               number of arguments
//	  per argument:
//	    uvarint + bytes     name (empty for positional arguments)
//	    byte                kind
//	    value               varint for integers and booleans, 8 bytes
//	                        (IEEE 754, big endian) for floats, uvarint +
//	                        bytes for blobs, strings and times
func EncodeBatch(b *Batch) ([]byte, error) {
	size := 1 + binary.MaxVarintLen32
	for i := range b.Statements {
		st := &b.Statements[i]
		size += len(st.SQL) + 2*binary.MaxVarintLen32 + 1
		for j := range st.Args {
			a := &st.Args[j]
			size += len(a.Name) + len(a.Value.B) + len(a.Value.S) + 2*binary.MaxVarintLen64 + 1
		}
	}
	buf := make([]byte, 0, size)
	buf = append(buf, batchVersionBinary)
	buf = binary.AppendUvarint(buf, uint64(len(b.Statements)))
	for i := range b.Statements {
		st := &b.Statements[i]
		buf = appendString(buf, st.SQL)
		if st.Query {
			buf = append(buf, 1)
		} else {
			buf = append(buf, 0)
		}
		buf = binary.AppendUvarint(buf, uint64(len(st.Args)))
		for j := range st.Args {
			a := &st.Args[j]
			buf = appendString(buf, a.Name)
			var err error
			if buf, err = appendValue(buf, &a.Value); err != nil {
				return nil, fmt.Errorf("encode batch: %w", err)
			}
		}
	}
	return buf, nil
}

// appendValue appends the kind byte of v and its payload.
func appendValue(buf []byte, v *Value) ([]byte, error) {
	buf = append(buf, byte(v.Kind))
	switch v.Kind {
	case KindNull:
	case KindInt, KindBool:
		buf = binary.AppendVarint(buf, v.I)
	case KindFloat:
		buf = binary.BigEndian.AppendUint64(buf, math.Float64bits(v.F))
	case KindBytes:
		buf = binary.AppendUvarint(buf, uint64(len(v.B)))
		buf = append(buf, v.B...)
	case KindString, KindTime:
		buf = appendString(buf, v.S)
	default:
		return nil, fmt.Errorf("unknown value kind %d", v.Kind)
	}
	return buf, nil
}

func appendString(buf []byte, s string) []byte {
	buf = binary.AppendUvarint(buf, uint64(len(s)))
	return append(buf, s...)
}

// DecodeBatch parses the output of EncodeBatch.
func DecodeBatch(data []byte) (*Batch, error) {
	if len(data) == 0 {
		return nil, errors.New("decode batch: empty input")
	}
	switch data[0] {
	case batchVersionBinary:
		r := reader{data: data[1:]}
		b := r.batch()
		if r.err != nil {
			return nil, fmt.Errorf("decode batch: %w", r.err)
		}
		if len(r.data) != 0 {
			return nil, errors.New("decode batch: trailing data")
		}
		return b, nil
	case batchVersionGob:
		var b Batch
		if err := gob.NewDecoder(bytes.NewReader(data[1:])).Decode(&b); err != nil {
			return nil, fmt.Errorf("decode batch: %w", err)
		}
		return &b, nil
	default:
		return nil, fmt.Errorf("decode batch: unknown version %d", data[0])
	}
}

var errTruncated = errors.New("truncated or corrupt input")

// reader decodes the binary batch format. After the first failure every
// method returns zero values and err stays set.
type reader struct {
	data []byte
	err  error
}

func (r *reader) fail() { r.err, r.data = errTruncated, nil }

func (r *reader) byte() byte {
	if len(r.data) < 1 {
		r.fail()
		return 0
	}
	b := r.data[0]
	r.data = r.data[1:]
	return b
}

func (r *reader) uvarint() uint64 {
	v, n := binary.Uvarint(r.data)
	if n <= 0 {
		r.fail()
		return 0
	}
	r.data = r.data[n:]
	return v
}

func (r *reader) varint() int64 {
	v, n := binary.Varint(r.data)
	if n <= 0 {
		r.fail()
		return 0
	}
	r.data = r.data[n:]
	return v
}

// count reads a number of elements that each take at least one byte, which
// bounds it by the remaining input and keeps corrupt data from causing a
// huge allocation.
func (r *reader) count() int {
	n := r.uvarint()
	if n > uint64(len(r.data)) {
		r.fail()
		return 0
	}
	return int(n)
}

func (r *reader) bytes() []byte {
	n := r.count()
	if r.err != nil {
		return nil
	}
	b := r.data[:n]
	r.data = r.data[n:]
	return b
}

// value reads what appendValue wrote.
func (r *reader) value(v *Value) {
	v.Kind = Kind(r.byte())
	switch v.Kind {
	case KindNull:
	case KindInt, KindBool:
		v.I = r.varint()
	case KindFloat:
		if len(r.data) < 8 {
			r.fail()
			return
		}
		v.F = math.Float64frombits(binary.BigEndian.Uint64(r.data))
		r.data = r.data[8:]
	case KindBytes:
		// Copied: the input buffer belongs to the caller.
		v.B = append([]byte{}, r.bytes()...)
	case KindString, KindTime:
		v.S = string(r.bytes())
	default:
		r.fail()
	}
}

// MarshalBinary implements encoding.BinaryMarshaler. Result sets travel
// between nodes inside gob encoded messages; gob uses this compact form
// instead of encoding every cell as a struct.
//
// The format is: uvarint column count, the column names, the declared
// types (uvarint + bytes each), uvarint row count, and the cells of every
// row in the value encoding described at EncodeBatch.
func (r *Rows) MarshalBinary() ([]byte, error) {
	size := 2 * binary.MaxVarintLen32
	for _, c := range r.Columns {
		size += len(c) + 2*binary.MaxVarintLen32 + 16
	}
	size += len(r.Data) * len(r.Columns) * 10
	buf := make([]byte, 0, size)
	buf = binary.AppendUvarint(buf, uint64(len(r.Columns)))
	for i, c := range r.Columns {
		buf = appendString(buf, c)
		decl := ""
		if i < len(r.DeclTypes) {
			decl = r.DeclTypes[i]
		}
		buf = appendString(buf, decl)
	}
	buf = binary.AppendUvarint(buf, uint64(len(r.Data)))
	for _, row := range r.Data {
		if len(row) != len(r.Columns) {
			return nil, fmt.Errorf("encode rows: row has %d values for %d columns", len(row), len(r.Columns))
		}
		for i := range row {
			var err error
			if buf, err = appendValue(buf, &row[i]); err != nil {
				return nil, fmt.Errorf("encode rows: %w", err)
			}
		}
	}
	return buf, nil
}

// UnmarshalBinary implements encoding.BinaryUnmarshaler.
func (r *Rows) UnmarshalBinary(data []byte) error {
	rd := reader{data: data}
	ncols := rd.uvarint()
	// Every column takes at least two bytes. The bound is checked before
	// the count is used as a length.
	if ncols > uint64(len(rd.data)/2) {
		rd.fail()
	}
	if rd.err != nil {
		return fmt.Errorf("decode rows: %w", rd.err)
	}
	cols := int(ncols)
	out := Rows{Columns: make([]string, cols), DeclTypes: make([]string, cols)}
	for i := 0; i < cols; i++ {
		out.Columns[i] = string(rd.bytes())
		out.DeclTypes[i] = string(rd.bytes())
	}
	rows := rd.uvarint()
	// Every cell takes at least one byte; a row without columns takes none,
	// so its count is capped separately.
	if cols > 0 && rows > uint64(len(rd.data)/cols) || cols == 0 && rows > 1<<20 {
		rd.fail()
	}
	if rd.err != nil {
		return fmt.Errorf("decode rows: %w", rd.err)
	}
	if rows > 0 {
		out.Data = make([][]Value, rows)
		cells := make([]Value, int(rows)*cols)
		for i := range out.Data {
			row := cells[i*cols : (i+1)*cols : (i+1)*cols]
			for j := range row {
				rd.value(&row[j])
			}
			out.Data[i] = row
		}
	}
	if rd.err != nil {
		return fmt.Errorf("decode rows: %w", rd.err)
	}
	if len(rd.data) != 0 {
		return errors.New("decode rows: trailing data")
	}
	*r = out
	return nil
}

func (r *reader) batch() *Batch {
	b := &Batch{}
	if n := r.count(); n > 0 {
		b.Statements = make([]Statement, n)
	}
	for i := range b.Statements {
		st := &b.Statements[i]
		st.SQL = string(r.bytes())
		st.Query = r.byte() != 0
		if n := r.count(); n > 0 {
			st.Args = make([]Arg, n)
		}
		for j := range st.Args {
			a := &st.Args[j]
			a.Name = string(r.bytes())
			r.value(&a.Value)
			if r.err != nil {
				return nil
			}
		}
		if r.err != nil {
			return nil
		}
	}
	return b
}
