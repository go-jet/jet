package postgres

import "testing"

func TestReturningOldAndNew(t *testing.T) {
	id := IntegerColumn("id")
	value := IntegerColumn("Order")
	tbl := NewTable("", "items", "", id, value)

	t.Run("update with aliases", func(t *testing.T) {
		stmt := tbl.UPDATE(value).SET(20).WHERE(id.EQ(Int(1))).
			RETURNING(OLD(value).AS("before"), NEW(value).AS("after"), id)
		assertStatementSql(t, stmt, `
UPDATE items
SET "Order" = $1
WHERE items.id = $2
RETURNING old."Order" AS "before",
          new."Order" AS "after",
          items.id AS "items.id";
`, 20, int64(1))
	})

	t.Run("insert with default aliases", func(t *testing.T) {
		stmt := tbl.INSERT(id, value).VALUES(1, 10).RETURNING(OLD(value), NEW(value))
		assertStatementSql(t, stmt, `
INSERT INTO items (id, "Order")
VALUES ($1, $2)
RETURNING old."Order" AS "old.Order",
          new."Order" AS "new.Order";
`, 1, 10)
	})

	t.Run("delete with default aliases", func(t *testing.T) {
		stmt := tbl.DELETE().WHERE(id.EQ(Int(1))).RETURNING(OLD(value), NEW(value))
		assertStatementSql(t, stmt, `
DELETE FROM items
WHERE items.id = $1
RETURNING old."Order" AS "old.Order",
          new."Order" AS "new.Order";
`, int64(1))
	})
}
