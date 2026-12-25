package command

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestValueRoundTrip(t *testing.T) {
	now := time.Date(2026, 12, 24, 10, 30, 0, 123456789, time.FixedZone("", 3600))
	cases := []struct {
		name string
		in   any
		want any
	}{
		{"nil", nil, nil},
		{"int", int64(-42), int64(-42)},
		{"float", 3.5, 3.5},
		{"true", true, true},
		{"false", false, false},
		{"bytes", []byte{0, 1, 2}, []byte{0, 1, 2}},
		{"empty bytes", []byte{}, []byte{}},
		{"nil bytes", []byte(nil), nil},
		{"string", "hello", "hello"},
		{"empty string", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v, err := ToValue(tc.in)
			if err != nil {
				t.Fatal(err)
			}
			var buf bytes.Buffer
			if err := gob.NewEncoder(&buf).Encode(v); err != nil {
				t.Fatal(err)
			}
			var out Value
			if err := gob.NewDecoder(&buf).Decode(&out); err != nil {
				t.Fatal(err)
			}
			if got := out.Any(); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %#v want %#v", got, tc.want)
			}
		})
	}

	v, err := ToValue(now)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := v.Any().(time.Time)
	if !ok || !got.Equal(now) {
		t.Fatalf("time round trip: got %v want %v", v.Any(), now)
	}
}

func TestToValueUnsupported(t *testing.T) {
	if _, err := ToValue(struct{}{}); !errors.Is(err, ErrUnsupportedType) {
		t.Fatalf("got %v", err)
	}
	if _, err := ToValue(int(1)); !errors.Is(err, ErrUnsupportedType) {
		t.Fatalf("got %v", err)
	}
}

func TestBytesAreCopied(t *testing.T) {
	src := []byte{1, 2, 3}
	v, _ := ToValue(src)
	src[0] = 9
	if v.B[0] != 1 {
		t.Fatal("ToValue must copy byte slices")
	}
}

func TestBadTimeFallsBackToString(t *testing.T) {
	v := Value{Kind: KindTime, S: "not a time"}
	if v.Any() != "not a time" {
		t.Fatalf("got %#v", v.Any())
	}
}

func TestBatchRoundTrip(t *testing.T) {
	iv, _ := ToValue(int64(7))
	sv, _ := ToValue("x")
	in := &Batch{Statements: []Statement{
		{SQL: "INSERT INTO t VALUES(?, :n)", Args: []Arg{{Value: iv}, {Name: "n", Value: sv}}},
		{SQL: "SELECT 1", Query: true},
	}}
	data, err := EncodeBatch(in)
	if err != nil {
		t.Fatal(err)
	}
	out, err := DecodeBatch(data)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("got %#v want %#v", out, in)
	}
}

func TestDecodeBatchErrors(t *testing.T) {
	iv, _ := ToValue(int64(-7))
	good, err := EncodeBatch(&Batch{Statements: []Statement{{SQL: "INSERT INTO t VALUES(?, ?)", Query: true, Args: []Arg{{Value: iv}, {Name: "n", Value: Value{Kind: KindFloat, F: 1.5}}}}}})
	if err != nil {
		t.Fatal(err)
	}
	bad := [][]byte{
		nil,
		{99, 1, 2},
		{batchVersionGob, 0xff, 0xff},
		{batchVersionBinary},
		{batchVersionBinary, 0xff, 0xff, 0xff, 0xff, 0x0f},           // absurd statement count
		{batchVersionBinary, 1, 3, 'a'},                              // SQL shorter than announced
		{batchVersionBinary, 1, 1, 'a', 0, 1, 0, 200},                // unknown value kind
		{batchVersionBinary, 1, 1, 'a', 0, 1, 0, byte(KindFloat), 1}, // short float
		append(append([]byte{}, good...), 0),                         // trailing data
	}
	// Every truncation of a valid encoding is invalid.
	for i := 1; i < len(good); i++ {
		bad = append(bad, good[:i])
	}
	for _, data := range bad {
		if _, err := DecodeBatch(data); err == nil {
			t.Fatalf("expected error for %v", data)
		}
	}
	if _, err := EncodeBatch(&Batch{Statements: []Statement{{Args: []Arg{{Value: Value{Kind: 200}}}}}}); err == nil {
		t.Fatal("expected an error for an unknown kind")
	}
}

// TestDecodeGobBatch checks that entries written in the first log format
// can still be read.
func TestDecodeGobBatch(t *testing.T) {
	sv, _ := ToValue("x")
	in := &Batch{Statements: []Statement{{SQL: "INSERT INTO t VALUES(?)", Args: []Arg{{Value: sv}}}}}
	var buf bytes.Buffer
	buf.WriteByte(batchVersionGob)
	if err := gob.NewEncoder(&buf).Encode(in); err != nil {
		t.Fatal(err)
	}
	out, err := DecodeBatch(buf.Bytes())
	if err != nil || !reflect.DeepEqual(in, out) {
		t.Fatalf("got %#v, %v", out, err)
	}
}

func TestBatchRoundTripAllKinds(t *testing.T) {
	var args []Arg
	for _, v := range []any{nil, int64(0), int64(-1 << 62), int64(1<<63 - 1), 3.25, math.Inf(-1), true, false, []byte{}, []byte{0, 1, 2}, "", "text", time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)} {
		val, err := ToValue(v)
		if err != nil {
			t.Fatal(err)
		}
		args = append(args, Arg{Value: val}, Arg{Name: "named", Value: val})
	}
	in := &Batch{Statements: []Statement{{SQL: "SELECT 1"}, {SQL: "", Query: true, Args: args}, {SQL: strings.Repeat("x", 70000)}}}
	data, err := EncodeBatch(in)
	if err != nil {
		t.Fatal(err)
	}
	out, err := DecodeBatch(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Statements) != 3 || out.Statements[2].SQL != in.Statements[2].SQL || !out.Statements[1].Query {
		t.Fatal("statements differ")
	}
	for i, a := range out.Statements[1].Args {
		want := in.Statements[1].Args[i]
		if a.Name != want.Name || !reflect.DeepEqual(a.Value.Any(), want.Value.Any()) {
			t.Fatalf("arg %d: got %#v want %#v", i, a, want)
		}
	}
	empty, err := EncodeBatch(&Batch{})
	if err != nil {
		t.Fatal(err)
	}
	if out, err := DecodeBatch(empty); err != nil || len(out.Statements) != 0 {
		t.Fatalf("empty batch: %#v, %v", out, err)
	}
}

// FuzzDecodeBatch checks that arbitrary input never panics and that
// whatever decodes also encodes to something that decodes to the same.
func FuzzDecodeBatch(f *testing.F) {
	sv, _ := ToValue("v")
	seed, _ := EncodeBatch(&Batch{Statements: []Statement{{SQL: "INSERT INTO t VALUES(?)", Args: []Arg{{Value: sv}}}}})
	f.Add(seed)
	f.Add([]byte{batchVersionBinary, 1, 1, 'a', 0, 1, 0, byte(KindFloat), 1})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 0 && data[0] == batchVersionGob {
			return
		}
		b, err := DecodeBatch(data)
		if err != nil {
			return
		}
		again, err := EncodeBatch(b)
		if err != nil {
			t.Fatal(err)
		}
		b2, err := DecodeBatch(again)
		if err != nil || len(b2.Statements) != len(b.Statements) {
			t.Fatalf("re-decode: %v", err)
		}
	})
}

func TestErrors(t *testing.T) {
	if AsError(nil) != nil {
		t.Fatal("nil must stay nil")
	}
	e := Errorf(ErrNoLeader, "no leader after %d tries", 3)
	if e.Error() != "no leader after 3 tries" {
		t.Fatal(e.Error())
	}
	wrapped := fmt.Errorf("ctx: %w", e)
	if AsError(wrapped) != e {
		t.Fatal("AsError must unwrap")
	}
	if !IsKind(wrapped, ErrNoLeader) || IsKind(wrapped, ErrSQL) {
		t.Fatal("IsKind mismatch")
	}
	plain := AsError(errors.New("boom"))
	if plain.Kind != ErrInternal || plain.Msg != "boom" {
		t.Fatalf("got %#v", plain)
	}
}

func BenchmarkEncodeBatch(b *testing.B) {
	iv, _ := ToValue(int64(7))
	sv, _ := ToValue("some string value")
	batch := &Batch{Statements: []Statement{{SQL: "INSERT INTO t(a, b) VALUES(?, ?)", Args: []Arg{{Value: iv}, {Value: sv}}}}}
	for b.Loop() {
		data, err := EncodeBatch(batch)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := DecodeBatch(data); err != nil {
			b.Fatal(err)
		}
	}
}

func sampleRows(n int) *Rows {
	r := &Rows{Columns: []string{"id", "v", "f", "b", "n"}, DeclTypes: []string{"INTEGER", "TEXT", "", "BLOB", ""}}
	for i := 0; i < n; i++ {
		r.Data = append(r.Data, []Value{
			{Kind: KindInt, I: int64(i) - 2},
			{Kind: KindString, S: fmt.Sprintf("value-%d", i)},
			{Kind: KindFloat, F: float64(i) / 3},
			{Kind: KindBytes, B: []byte{byte(i), 0, 255}},
			{Kind: KindNull},
		})
	}
	return r
}

func TestRowsBinaryRoundTrip(t *testing.T) {
	for _, in := range []*Rows{
		sampleRows(0),
		sampleRows(1),
		sampleRows(300),
		{},
		{Columns: []string{"only"}, DeclTypes: nil, Data: [][]Value{{{Kind: KindBool, I: 1}}, {{Kind: KindTime, S: "2026-01-02T03:04:05Z"}}}},
	} {
		data, err := in.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		var out Rows
		if err := out.UnmarshalBinary(data); err != nil {
			t.Fatal(err)
		}
		if len(out.Columns) != len(in.Columns) || len(out.DeclTypes) != len(in.Columns) || len(out.Data) != len(in.Data) {
			t.Fatalf("shape differs: %+v", out)
		}
		for i, row := range in.Data {
			for j, v := range row {
				if !reflect.DeepEqual(out.Data[i][j].Any(), v.Any()) || out.Data[i][j].Kind != v.Kind {
					t.Fatalf("cell %d,%d: got %#v want %#v", i, j, out.Data[i][j], v)
				}
			}
		}
		// Every truncation is rejected.
		for i := 0; i < len(data); i++ {
			if err := new(Rows).UnmarshalBinary(data[:i]); err == nil && len(in.Columns) > 0 {
				t.Fatalf("truncation at %d of %d accepted", i, len(data))
			}
		}
		if err := new(Rows).UnmarshalBinary(append(data, 0)); err == nil {
			t.Fatal("trailing data accepted")
		}
	}
	if _, err := (&Rows{Columns: []string{"a", "b"}, Data: [][]Value{{{}}}}).MarshalBinary(); err == nil {
		t.Fatal("expected an error for a short row")
	}
	if _, err := (&Rows{Columns: []string{"a"}, Data: [][]Value{{{Kind: 99}}}}).MarshalBinary(); err == nil {
		t.Fatal("expected an error for an unknown kind")
	}
	for _, bad := range [][]byte{{0xff, 0xff, 0xff, 0xff, 0x0f}, {1, 1, 'a', 0, 0xff, 0xff, 0xff, 0x0f}, {0, 0xff, 0xff, 0xff, 0x7f}} {
		if err := new(Rows).UnmarshalBinary(bad); err == nil {
			t.Fatalf("expected an error for %v", bad)
		}
	}
}

// TestRowsInsideGob checks the way result sets actually travel: as a field
// of a gob encoded message.
func TestRowsInsideGob(t *testing.T) {
	type message struct {
		Rows *Rows
		Resp *Response
	}
	in := message{Rows: sampleRows(3), Resp: &Response{Results: []StatementResult{{Rows: sampleRows(2)}, {Result: Result{RowsAffected: 4}}}}}
	var buf bytes.Buffer
	enc, dec := gob.NewEncoder(&buf), gob.NewDecoder(&buf)
	for range 2 { // twice on one stream, like a connection
		if err := enc.Encode(in); err != nil {
			t.Fatal(err)
		}
		var out message
		if err := dec.Decode(&out); err != nil {
			t.Fatal(err)
		}
		if len(out.Rows.Data) != 3 || out.Rows.Data[2][1].S != "value-2" || len(out.Resp.Results[0].Rows.Data) != 2 ||
			out.Resp.Results[1].Rows != nil || out.Resp.Results[1].Result.RowsAffected != 4 {
			t.Fatalf("got %+v", out)
		}
	}
	var none message
	if err := gob.NewDecoder(bytes.NewReader(func() []byte {
		var b bytes.Buffer
		_ = gob.NewEncoder(&b).Encode(message{})
		return b.Bytes()
	}())).Decode(&none); err != nil || none.Rows != nil {
		t.Fatalf("nil rows: %+v, %v", none, err)
	}
}

func FuzzUnmarshalRows(f *testing.F) {
	seed, _ := sampleRows(2).MarshalBinary()
	f.Add(seed)
	f.Fuzz(func(t *testing.T, data []byte) {
		var r Rows
		if err := r.UnmarshalBinary(data); err != nil {
			return
		}
		if _, err := r.MarshalBinary(); err != nil {
			t.Fatal(err)
		}
	})
}

func BenchmarkRowsBinary(b *testing.B) {
	rows := sampleRows(1000)
	b.ReportAllocs()
	for b.Loop() {
		data, err := rows.MarshalBinary()
		if err != nil {
			b.Fatal(err)
		}
		var out Rows
		if err := out.UnmarshalBinary(data); err != nil {
			b.Fatal(err)
		}
	}
}
