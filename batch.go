package msql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"

	"github.com/tpyle/msql/internal/command"
)

// Statement is one SQL statement of a batch, with its arguments.
type Statement struct {
	// SQL is the statement text.
	SQL string
	// Args are the values for the statement's parameters, as they would be
	// passed to sql.DB.Exec. Use sql.Named for named parameters.
	Args []any
}

// ExecBatch applies several write statements as one atomic unit: either
// all of them take effect or, when one fails, none does. It returns one
// result per statement.
//
// The whole batch travels to the leader in a single round trip and is
// replicated as one entry. That is its advantage over a read-write
// transaction started on another node, which costs a round trip per
// statement and holds the cluster-wide write lock for as long as they
// take; with a slow link to the leader a batch is much cheaper for the
// whole cluster.
//
// The statements cannot be interleaved with reads by the program. Express
// conditions in SQL instead, for example with INSERT ... SELECT, UPDATE ...
// WHERE, or constraints, whose violation undoes the batch.
func (n *Node) ExecBatch(ctx context.Context, stmts ...Statement) ([]sql.Result, error) {
	if len(stmts) == 0 {
		return nil, errors.New("msql: a batch needs at least one statement")
	}
	batch := &command.Batch{Statements: make([]command.Statement, len(stmts))}
	for i, s := range stmts {
		args, err := namedValues(s.Args)
		if err != nil {
			return nil, fmt.Errorf("msql: statement %d of the batch: %w", i+1, err)
		}
		if batch.Statements[i], err = toStatement(s.SQL, args); err != nil {
			return nil, fmt.Errorf("msql: statement %d of the batch: %w", i+1, err)
		}
	}
	resp, err := n.c.Execute(ctx, batch)
	if err != nil {
		return nil, convertErr(err)
	}
	out := make([]sql.Result, len(resp.Results))
	for i, r := range resp.Results {
		out[i] = result{r.Result}
	}
	return out, nil
}

// namedValues converts arguments as given to database/sql into driver
// values, the way database/sql does for a driver without its own
// converter.
func namedValues(args []any) ([]driver.NamedValue, error) {
	out := make([]driver.NamedValue, len(args))
	for i, a := range args {
		nv := driver.NamedValue{Ordinal: i + 1}
		if named, ok := a.(sql.NamedArg); ok {
			nv.Name, a = named.Name, named.Value
		}
		v, err := driver.DefaultParameterConverter.ConvertValue(a)
		if err != nil {
			return nil, fmt.Errorf("argument %d: %w", i+1, err)
		}
		nv.Value = v
		out[i] = nv
	}
	return out, nil
}
