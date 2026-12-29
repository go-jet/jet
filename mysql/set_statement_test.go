package mysql

import (
	"testing"
)

func TestSelectSets(t *testing.T) {
	select1 := SELECT(table1ColBool).FROM(table1)
	select2 := SELECT(table2ColBool).FROM(table2)

	assertStatementSql(t, select1.UNION(select2), `
(
     SELECT table1.col_bool AS "table1.col_bool"
     FROM db.table1
)
UNION
(
     SELECT table2.col_bool AS "table2.col_bool"
     FROM db.table2
);
`)
	assertStatementSql(t, select1.UNION_ALL(select2), `
(
     SELECT table1.col_bool AS "table1.col_bool"
     FROM db.table1
)
UNION ALL
(
     SELECT table2.col_bool AS "table2.col_bool"
     FROM db.table2
);
`)
}

func TestNestedSelectSets(t *testing.T) {
	select1 := SELECT(Int(1).AS("value"))
	select2 := SELECT(Int(2).AS("value"))
	select3 := SELECT(Int(3).AS("value"))

	// A nested set statement is serialized without redundant parentheses,
	// because MySQL/MariaDB don't accept a parenthesized set statement as a set statement
	// operand (issue #432).
	assertDebugStatementSql(t, UNION(UNION(select1, select2), select3), `
(
     SELECT 1 AS "value"
)
UNION
(
     SELECT 2 AS "value"
)
UNION
(
     SELECT 3 AS "value"
);
`)
	// query arguments are passed in the order of the flattened select statements
	assertStatementSql(t, UNION(UNION(select1, select2), select3), `
(
     SELECT ? AS "value"
)
UNION
(
     SELECT ? AS "value"
)
UNION
(
     SELECT ? AS "value"
);
`, int64(1), int64(2), int64(3))
	assertDebugStatementSql(t, select1.UNION(select2).UNION(select3), `
(
     SELECT 1 AS "value"
)
UNION
(
     SELECT 2 AS "value"
)
UNION
(
     SELECT 3 AS "value"
);
`)
	// both set statements eliminate duplicates, so the right-hand nested set statement can be merged
	assertDebugStatementSql(t, UNION(select1, UNION(select2, select3)), `
(
     SELECT 1 AS "value"
)
UNION
(
     SELECT 2 AS "value"
)
UNION
(
     SELECT 3 AS "value"
);
`)
	assertDebugStatementSql(t, UNION_ALL(UNION_ALL(select1, select2), select3), `
(
     SELECT 1 AS "value"
)
UNION ALL
(
     SELECT 2 AS "value"
)
UNION ALL
(
     SELECT 3 AS "value"
);
`)
}

func TestNestedSelectSetsParentheses(t *testing.T) {
	select1 := SELECT(Int(1).AS("value"))
	select2 := SELECT(Int(2).AS("value"))
	select3 := SELECT(Int(3).AS("value"))

	// ORDER BY and LIMIT of a nested set statement apply to the nested result only,
	// so the parentheses are semantically required.
	assertDebugStatementSql(t, UNION(UNION(select1, select2).ORDER_BY(Int(1)).LIMIT(2), select3), `
(
     (
          SELECT 1 AS "value"
     )
     UNION
     (
          SELECT 2 AS "value"
     )
     ORDER BY 1
     LIMIT 2
)
UNION
(
     SELECT 3 AS "value"
);
`)
	// UNION_ALL and UNION eliminate duplicates differently,
	// so the right-hand nested set statement can not be merged.
	assertDebugStatementSql(t, UNION(select1, UNION_ALL(select2, select3)), `
(
     SELECT 1 AS "value"
)
UNION
(
     (
          SELECT 2 AS "value"
     )
     UNION ALL
     (
          SELECT 3 AS "value"
     )
);
`)
}
