package sqlite

import (
	"testing"
)

func TestSelectSets(t *testing.T) {
	select1 := SELECT(table1ColBool).FROM(table1)
	select2 := SELECT(table2ColBool).FROM(table2)

	assertStatementSql(t, select1.UNION(select2), `

SELECT table1.col_bool AS "table1.col_bool"
FROM db.table1

UNION

SELECT table2.col_bool AS "table2.col_bool"
FROM db.table2;
`)
	assertStatementSql(t, select1.UNION_ALL(select2), `

SELECT table1.col_bool AS "table1.col_bool"
FROM db.table1

UNION ALL

SELECT table2.col_bool AS "table2.col_bool"
FROM db.table2;
`)
}

func TestSelectSetOffsetWithoutLimit(t *testing.T) {
	assertStatementSql(t, SELECT(Int(1)).UNION_ALL(SELECT(Int(2))).OFFSET(1), `

SELECT ?

UNION ALL

SELECT ?
LIMIT ?
OFFSET ?;
`, int64(1), int64(2), int64(-1), int64(1))
}
