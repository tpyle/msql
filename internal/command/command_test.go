package command

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"reflect"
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
	for _, data := range [][]byte{nil, {99, 1, 2}, {batchVersion, 0xff, 0xff}} {
		if _, err := DecodeBatch(data); err == nil {
			t.Fatalf("expected error for %v", data)
		}
	}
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
