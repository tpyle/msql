package msql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
)

// Migration is one step in the evolution of the database schema.
//
// Every instance of the program passes the same list to WithMigrations.
// Open applies the migrations that the cluster has not seen yet, in order
// of Version, each one atomically and exactly once cluster-wide, no matter
// how many nodes start at the same time. Applied versions are recorded in
// the table named by MigrationsTable.
//
// Migrations that have been released must not be changed; add a new one
// instead.
type Migration struct {
	// Version orders the migrations. It must be positive and unique.
	Version int
	// Name is a human readable label stored alongside the version.
	Name string
	// SQL is executed when the migration is applied. It may contain
	// several statements separated by semicolons.
	SQL string
}

// MigrationsTable is the table that records applied migrations.
const MigrationsTable = "msql_migrations"

func sortMigrations(in []Migration) ([]Migration, error) {
	out := append([]Migration(nil), in...)
	sort.SliceStable(out, func(i, j int) bool { return out[i].Version < out[j].Version })
	for i, m := range out {
		if m.Version <= 0 {
			return nil, fmt.Errorf("msql: migration %q has a non-positive version %d", m.Name, m.Version)
		}
		if i > 0 && out[i-1].Version == m.Version {
			return nil, fmt.Errorf("msql: migration version %d is used more than once", m.Version)
		}
		if strings.TrimSpace(m.SQL) == "" {
			return nil, fmt.Errorf("msql: migration %d has no SQL", m.Version)
		}
	}
	return out, nil
}

// migrate applies the pending migrations. Each migration runs in one
// transaction together with the insert that records it, so a migration
// that two nodes try to apply concurrently takes effect once: the loser
// fails on the primary key and skips it.
func (n *Node) migrate(ctx context.Context, migrations []Migration) error {
	db := n.db
	if _, err := db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+MigrationsTable+
		"(version INTEGER PRIMARY KEY, name TEXT NOT NULL)"); err != nil {
		return fmt.Errorf("msql: prepare migrations table: %w", err)
	}
	applied, err := n.appliedMigrations(ctx)
	if err != nil {
		return err
	}
	for _, m := range migrations {
		if applied[m.Version] {
			continue
		}
		err := n.applyMigration(ctx, m)
		if err == nil {
			continue
		}
		// Another node may have applied it in the meantime.
		if now, qerr := n.appliedMigrations(ctx); qerr == nil && now[m.Version] {
			continue
		}
		return fmt.Errorf("msql: migration %d (%s): %w", m.Version, m.Name, err)
	}
	return nil
}

func (n *Node) appliedMigrations(ctx context.Context) (map[int]bool, error) {
	rows, err := n.db.QueryContext(WithConsistency(ctx, ReadLinearizable), "SELECT version FROM "+MigrationsTable)
	if err != nil {
		return nil, fmt.Errorf("msql: read applied migrations: %w", err)
	}
	defer func() { _ = rows.Close() }()
	applied := make(map[int]bool)
	for rows.Next() {
		var v int
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		applied[v] = true
	}
	return applied, rows.Err()
}

func (n *Node) applyMigration(ctx context.Context, m Migration) (err error) {
	tx, err := n.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, ignoreTxDone(tx.Rollback()))
		}
	}()
	if _, err = tx.ExecContext(ctx, "INSERT INTO "+MigrationsTable+"(version, name) VALUES(?, ?)", m.Version, m.Name); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, m.SQL); err != nil {
		return err
	}
	return tx.Commit()
}

func ignoreTxDone(err error) error {
	if errors.Is(err, sql.ErrTxDone) {
		return nil
	}
	return err
}
