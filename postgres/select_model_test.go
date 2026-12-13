package postgres

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSelectModel(t *testing.T) {
	type user struct {
		ID        int64
		Display   string `column:"title"`
		StartedAt *time.Time
	}

	id := IntegerColumn("id")
	title := StringColumn("title")
	start := TimestampzColumn("started_at")
	users := NewTable("", "users", "", id, title, start)
	name := "Alice's account"
	lookup := SELECT(Int(1)).FROM(users).WHERE(id.EQ(Int(42)))

	t.Run("conditional insert", func(t *testing.T) {
		stmt := users.INSERT(id, title, start).QUERY(
			SELECT_MODEL(&user{ID: 42, Display: name}, ColumnList{id, title, start}).
				WHERE(NOT(EXISTS(lookup))),
		)

		assertStatementSql(t, stmt, `
INSERT INTO users (id, title, started_at) (
     SELECT $1,
          $2,
          $3
     WHERE NOT (EXISTS (
                SELECT $4
                FROM users
                WHERE users.id = $5
           ))
);
`, int64(42), name, nil, int64(1), int64(42))
	})

	t.Run("projection order and pointer values", func(t *testing.T) {
		startedAt := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
		assertStatementSql(t, SELECT_MODEL(user{ID: 42, Display: name, StartedAt: &startedAt}, start, title, id), `
SELECT $1,
     $2,
     $3;
`, startedAt, name, int64(42))
	})

	t.Run("invalid input", func(t *testing.T) {
		require.PanicsWithValue(t, "jet: SELECT_MODEL requires at least one column", func() { SELECT_MODEL(user{}) })
		require.PanicsWithValue(t, "missing struct field for column : id", func() { SELECT_MODEL(struct{}{}, id) })
	})
}
