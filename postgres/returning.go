package postgres

import "github.com/go-jet/jet/v2/internal/jet"

// OLD returns a column's value before a mutation. Use it in RETURNING on
// PostgreSQL 18 or later. The result is NULL if there is no old row.
func OLD(column Column) Expression {
	return jet.NewColumnImpl(column.Name(), "old", nil)
}

// NEW returns a column's value after a mutation. Use it in RETURNING on
// PostgreSQL 18 or later. The result is NULL if there is no new row.
func NEW(column Column) Expression {
	return jet.NewColumnImpl(column.Name(), "new", nil)
}
