package mysql

import (
	"github.com/go-jet/jet/v2/internal/jet"
	"github.com/go-jet/jet/v2/internal/utils/is"
)

// UNION effectively appends the result of sub-queries(select statements) into single query.
// It eliminates duplicate rows from its result.
func UNION(lhs, rhs jet.SerializerStatement, selects ...jet.SerializerStatement) SetStatement {
	return newSetStatementImpl(union, false, toSelectList(lhs, rhs, selects...))
}

// UNION_ALL effectively appends the result of sub-queries(select statements) into single query.
// It does not eliminates duplicate rows from its result.
func UNION_ALL(lhs, rhs jet.SerializerStatement, selects ...jet.SerializerStatement) SetStatement {
	return newSetStatementImpl(union, true, toSelectList(lhs, rhs, selects...))
}

type SetStatement interface {
	setOperators

	ORDER_BY(orderByClauses ...OrderByClause) SetStatement

	LIMIT(limit int64) SetStatement
	OFFSET(offset int64) SetStatement

	AsTable(alias string) SelectTable
}

type setOperators interface {
	jet.Statement
	jet.HasProjections
	jet.Expression

	UNION(rhs SelectStatement) SetStatement
	UNION_ALL(rhs SelectStatement) SetStatement
}

type setOperatorsImpl struct {
	root setOperators
}

func (s *setOperatorsImpl) UNION(rhs SelectStatement) SetStatement {
	return UNION(s.root, rhs)
}

func (s *setOperatorsImpl) UNION_ALL(rhs SelectStatement) SetStatement {
	return UNION_ALL(s.root, rhs)
}

type setStatementImpl struct {
	jet.ExpressionStatement

	setOperatorsImpl

	setOperator jet.ClauseSetStmtOperator
}

func newSetStatementImpl(operator string, all bool, selects []jet.SerializerStatement) SetStatement {
	newSetStatement := &setStatementImpl{}
	newSetStatement.ExpressionStatement = jet.NewExpressionStatementImpl(Dialect, jet.SetStatementType, newSetStatement,
		&newSetStatement.setOperator)

	newSetStatement.setOperator.Operator = operator
	newSetStatement.setOperator.All = all
	newSetStatement.setOperator.Selects = flattenSetStatementSelects(operator, all, selects)
	newSetStatement.setOperator.Limit.Count = -1

	newSetStatement.setOperatorsImpl.root = newSetStatement

	return newSetStatement
}

func (s *setStatementImpl) ORDER_BY(orderByClauses ...OrderByClause) SetStatement {
	s.setOperator.OrderBy.List = orderByClauses
	return s
}

func (s *setStatementImpl) LIMIT(limit int64) SetStatement {
	s.setOperator.Limit.Count = limit
	return s
}

func (s *setStatementImpl) OFFSET(offset int64) SetStatement {
	s.setOperator.Offset.Count = Int(offset)
	return s
}

func (s *setStatementImpl) AsTable(alias string) SelectTable {
	return newSelectTable(s, alias, nil)
}

const (
	union = "UNION"
)

func toSelectList(lhs, rhs jet.SerializerStatement, selects ...jet.SerializerStatement) []jet.SerializerStatement {
	return append([]jet.SerializerStatement{lhs, rhs}, selects...)
}

// flattenSetStatementSelects merges nested set statements into the parent select list.
//
// A nested set statement is serialized wrapped in parentheses, but MySQL/MariaDB don't accept
// a parenthesized set statement, like '(SELECT 1) UNION (SELECT 2)', as an operand of another
// set statement (MariaDB 10.3 fails with a syntax error). The parentheses are only semantically
// necessary if the nested statement has its own ORDER BY, LIMIT, or OFFSET clause, or if merging
// it would change which rows are eliminated as duplicates.
func flattenSetStatementSelects(operator string, all bool, selects []jet.SerializerStatement) []jet.SerializerStatement {
	flattened := make([]jet.SerializerStatement, 0, len(selects))

	for i, selectStmt := range selects {
		nested, isSetStatement := selectStmt.(*setStatementImpl)
		if !isSetStatement || nested.hasOrderByLimitOrOffset() {
			flattened = append(flattened, selectStmt)
			continue
		}

		// A nested set statement on the left-hand side is always evaluated first, so it can
		// always be merged. On the right-hand side, it can be merged only if it eliminates
		// duplicates the same way, otherwise the merging would change the result.
		if i > 0 && (nested.setOperator.Operator != operator || nested.setOperator.All != all) {
			flattened = append(flattened, selectStmt)
			continue
		}

		flattened = append(flattened, nested.setOperator.Selects...)
	}

	return flattened
}

func (s *setStatementImpl) hasOrderByLimitOrOffset() bool {
	return len(s.setOperator.OrderBy.List) > 0 ||
		s.setOperator.Limit.Count >= 0 ||
		!is.Nil(s.setOperator.Offset.Count)
}
