package discovery

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

type fakeResolver struct {
	hosts map[string][]string
}

func (f fakeResolver) LookupHost(_ context.Context, host string) ([]string, error) {
	ips, ok := f.hosts[host]
	if !ok {
		return nil, errors.New("no such host")
	}
	return ips, nil
}

func TestStatic(t *testing.T) {
	in := []string{"a:1", "b:2"}
	d := Static(in...)
	in[0] = "changed"
	got, err := d.Discover(context.Background())
	if err != nil || !reflect.DeepEqual(got, []string{"a:1", "b:2"}) {
		t.Fatalf("got %v, %v", got, err)
	}
	if got, _ := Static().Discover(context.Background()); len(got) != 0 {
		t.Fatalf("got %v", got)
	}
}

func TestDNS(t *testing.T) {
	r := fakeResolver{hosts: map[string][]string{"svc": {"10.0.0.1", "fd00::1"}, "empty": {}}}
	got, err := DNSWithResolver(r, "svc", 7000).Discover(context.Background())
	if err != nil || !reflect.DeepEqual(got, []string{"10.0.0.1:7000", "[fd00::1]:7000"}) {
		t.Fatalf("got %v, %v", got, err)
	}
	if got, err := DNSWithResolver(r, "empty", 1).Discover(context.Background()); err != nil || len(got) != 0 {
		t.Fatalf("got %v, %v", got, err)
	}
	if _, err := DNSWithResolver(r, "missing", 1).Discover(context.Background()); err == nil {
		t.Fatal("expected error")
	}
	// The default resolver handles literal addresses without a network.
	got, err = DNS("127.0.0.1", 9).Discover(context.Background())
	if err != nil || !reflect.DeepEqual(got, []string{"127.0.0.1:9"}) {
		t.Fatalf("got %v, %v", got, err)
	}
}

func TestFunc(t *testing.T) {
	want := errors.New("boom")
	if _, err := Func(func(context.Context) ([]string, error) { return nil, want }).Discover(context.Background()); err != want {
		t.Fatalf("got %v", err)
	}
}
