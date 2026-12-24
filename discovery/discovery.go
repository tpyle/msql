// Package discovery finds the addresses of existing cluster members so a
// new node knows whom to contact in order to join.
package discovery

import (
	"context"
	"fmt"
	"net"
	"strconv"
)

// Discoverer returns candidate addresses (host:port) of cluster members.
// It is called repeatedly while a node is trying to join, so it may return
// different results over time. Returning the node's own address is fine; it
// is ignored.
type Discoverer interface {
	Discover(ctx context.Context) ([]string, error)
}

// Func adapts a function to the Discoverer interface.
type Func func(ctx context.Context) ([]string, error)

// Discover implements Discoverer.
func (f Func) Discover(ctx context.Context) ([]string, error) { return f(ctx) }

// Static returns a Discoverer that always reports the given addresses.
func Static(addrs ...string) Discoverer {
	out := append([]string(nil), addrs...)
	return Func(func(context.Context) ([]string, error) { return out, nil })
}

// Resolver looks up the IP addresses of a host name. *net.Resolver
// implements it.
type Resolver interface {
	LookupHost(ctx context.Context, host string) ([]string, error)
}

// DNS returns a Discoverer that resolves host and pairs every resulting IP
// address with port. It suits environments where one DNS name lists all
// instances, such as a Kubernetes headless service.
func DNS(host string, port int) Discoverer {
	return DNSWithResolver(net.DefaultResolver, host, port)
}

// DNSWithResolver is like DNS but uses the given Resolver.
func DNSWithResolver(r Resolver, host string, port int) Discoverer {
	return Func(func(ctx context.Context) ([]string, error) {
		ips, err := r.LookupHost(ctx, host)
		if err != nil {
			return nil, fmt.Errorf("discovery: resolve %q: %w", host, err)
		}
		out := make([]string, 0, len(ips))
		for _, ip := range ips {
			out = append(out, net.JoinHostPort(ip, strconv.Itoa(port)))
		}
		return out, nil
	})
}
