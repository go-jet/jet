package postgres

import "testing"

func TestTableSample(t *testing.T) {
	assertSerialize(t, TABLESAMPLE(table1, System, Float(10)), `db.table1 TABLESAMPLE SYSTEM($1)`, 10.0)
	assertSerialize(t, TABLESAMPLE(table1, Bernoulli, Float(25), Float(0.5)), `db.table1 TABLESAMPLE BERNOULLI($1) REPEATABLE($2)`, 25.0, 0.5)
	assertSerialize(t, TABLESAMPLE(table1, SystemRows, Int(100)).INNER_JOIN(table2, table1ColInt.EQ(table2ColInt)), `db.table1 TABLESAMPLE SYSTEM_ROWS($1)
INNER JOIN db.table2 ON (table1.col_int = table2.col_int)`, int64(100))
}

func TestTableSampleAliasAndSelect(t *testing.T) {
	id := IntegerColumn("id")
	table := NewTable("example", "events", "sample", id)
	query := TABLESAMPLE(table, SystemRows, Int(8)).SELECT(id).WHERE(id.GT(Int(1)))
	assertStatementSql(t, query, `
SELECT sample.id AS "sample.id"
FROM example.events AS sample TABLESAMPLE SYSTEM_ROWS($1)
WHERE sample.id > $2;
`, int64(8), int64(1))
	assertSerialize(t, TABLESAMPLE(table, SystemTime, Int(25)), `example.events AS sample TABLESAMPLE SYSTEM_TIME($1)`, int64(25))
}

func TestTableSampleInvalidArguments(t *testing.T) {
	assertSerializeErr(t, TABLESAMPLE(nil, System, Int(1)), "jet: TABLESAMPLE requires a table and sampling argument")
	assertSerializeErr(t, TABLESAMPLE(table1, System, nil), "jet: TABLESAMPLE requires a table and sampling argument")
	assertSerializeErr(t, TABLESAMPLE(table1, SamplingMethod(-1), Int(1)), "jet: unknown TABLESAMPLE sampling method")
	assertSerializeErr(t, TABLESAMPLE(table1, System, Int(1), nil), "jet: TABLESAMPLE requires a single non-nil REPEATABLE seed for SYSTEM or BERNOULLI")
	assertSerializeErr(t, TABLESAMPLE(table1, SystemRows, Int(1), Int(1)), "jet: TABLESAMPLE requires a single non-nil REPEATABLE seed for SYSTEM or BERNOULLI")
	assertSerializeErr(t, TABLESAMPLE(table1, System, Int(1), Int(1), Int(2)), "jet: TABLESAMPLE requires a single non-nil REPEATABLE seed for SYSTEM or BERNOULLI")
}
