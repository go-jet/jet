package postgres

import (
	"github.com/go-jet/jet/v2/internal/jet"
	"github.com/go-jet/jet/v2/internal/utils/is"
)

// SamplingMethod identifies a PostgreSQL TABLESAMPLE sampling method.
type SamplingMethod int

const (
	// System samples blocks using a percentage of the table.
	System SamplingMethod = iota
	// Bernoulli samples individual rows using a percentage of the table.
	Bernoulli
	// SystemRows samples a requested row count (requires tsm_system_rows).
	SystemRows
	// SystemTime samples for a requested time in milliseconds (requires tsm_system_time).
	SystemTime
)

// TABLESAMPLE wraps a base table in a PostgreSQL TABLESAMPLE clause.
// Use an optional repeatable seed with System or Bernoulli only.
// Sampling arguments and the seed are serialized as normal Jet expressions.
func TABLESAMPLE(table Table, method SamplingMethod, argument Expression, repeatable ...Expression) ReadableTable {
	sample := &sampleTableImpl{Serializer: jet.NewSerializerClauseImpl(tableSampleClause{
		table: table, method: method, argument: argument, repeatable: repeatable,
	})}
	sample.readableTableInterfaceImpl.root = sample
	return sample
}

type sampleTableImpl struct {
	readableTableInterfaceImpl
	jet.Serializer
}

type tableSampleClause struct {
	table      Table
	method     SamplingMethod
	argument   Expression
	repeatable []Expression
}

func (c tableSampleClause) Serialize(statement jet.StatementType, out *jet.SQLBuilder, options ...jet.SerializeOption) {
	if is.Nil(c.table) || is.Nil(c.argument) {
		panic("jet: TABLESAMPLE requires a table and sampling argument")
	}
	var method string
	switch c.method {
	case System:
		method = "SYSTEM("
	case Bernoulli:
		method = "BERNOULLI("
	case SystemRows:
		method = "SYSTEM_ROWS("
	case SystemTime:
		method = "SYSTEM_TIME("
	default:
		panic("jet: unknown TABLESAMPLE sampling method")
	}
	if len(c.repeatable) > 1 || (len(c.repeatable) == 1 && (is.Nil(c.repeatable[0]) || c.method == SystemRows || c.method == SystemTime)) {
		panic("jet: TABLESAMPLE requires a single non-nil REPEATABLE seed for SYSTEM or BERNOULLI")
	}
	jet.Serialize(c.table, statement, out, options...)
	out.WriteString("TABLESAMPLE")
	out.WriteString(method)
	jet.Serialize(c.argument, statement, out)
	out.WriteString(")")
	if len(c.repeatable) == 1 {
		out.WriteString("REPEATABLE(")
		jet.Serialize(c.repeatable[0], statement, out)
		out.WriteString(")")
	}
}
