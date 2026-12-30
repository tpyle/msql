package msql

import (
	"context"
	"time"
)

// ReadConsistency selects how fresh the data returned by a query must be.
type ReadConsistency int

const (
	// ReadLocal serves queries from the node's own copy of the database.
	// It is fast and works without a leader, but the copy can lag slightly
	// behind writes made through other nodes. A node always observes the
	// writes it made itself.
	ReadLocal ReadConsistency = iota
	// ReadLinearizable guarantees that a query observes every write
	// acknowledged anywhere in the cluster before the query started. The
	// query is served by the leader, which first confirms its leadership
	// with a majority, so it costs a network round trip and fails when no
	// leader is available.
	ReadLinearizable
)

// String returns the name of the consistency level.
func (r ReadConsistency) String() string {
	switch r {
	case ReadLocal:
		return "local"
	case ReadLinearizable:
		return "linearizable"
	default:
		return "unknown"
	}
}

type consistencyKey struct{}

// WithConsistency returns a context that overrides the node's default read
// consistency for the queries and transactions started with it.
func WithConsistency(ctx context.Context, level ReadConsistency) context.Context {
	return context.WithValue(ctx, consistencyKey{}, level)
}

func consistencyFrom(ctx context.Context, fallback ReadConsistency) ReadConsistency {
	if level, ok := ctx.Value(consistencyKey{}).(ReadConsistency); ok {
		return level
	}
	return fallback
}

type stalenessKey struct{}

// WithStaleness returns a context that overrides the node's staleness
// bound (see WithMaxStaleness) for the queries and transactions started
// with it. A bound of zero or less removes the limit.
func WithStaleness(ctx context.Context, bound time.Duration) context.Context {
	return context.WithValue(ctx, stalenessKey{}, bound)
}

func stalenessFrom(ctx context.Context, fallback time.Duration) time.Duration {
	if bound, ok := ctx.Value(stalenessKey{}).(time.Duration); ok {
		return bound
	}
	return fallback
}
