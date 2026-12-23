package qrm

import (
	"errors"
	"reflect"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// upperString is a string type that changes the value in its Scan method
type upperString string

func (u *upperString) Scan(value interface{}) error {
	switch val := value.(type) {
	case string:
		*u = upperString("UPPER " + val)
	case []byte:
		*u = upperString("UPPER " + string(val))
	default:
		return errors.New("unsupported type")
	}
	return nil
}

// opaqueNumber, like decimal.Decimal, has no exported fields. It can be filled only by its Scan method.
type opaqueNumber struct {
	digits string
}

func (o *opaqueNumber) Scan(value interface{}) error {
	bytes, ok := value.([]byte)
	if !ok {
		return errors.New("unsupported type")
	}
	o.digits = string(bytes)
	return nil
}

// scannerBytes has the same underlying type as the value returned from the driver
type scannerBytes []byte

func (s *scannerBytes) Scan(value interface{}) error {
	*s = append(scannerBytes("scanned "), value.([]byte)...)
	return nil
}

// address can be scanned from a single column, but its fields can also be mapped from separate columns
type address struct {
	Street string
}

func (a *address) Scan(value interface{}) error {
	return errors.New("address should be mapped by fields")
}

// scanRows maps every value in columnValues as a new row with a single column
func scanRows(columnAlias string, dest interface{}, columnValues ...interface{}) error {
	scanContext := &ScanContext{
		row:                      createScanSlice(1),
		uniqueDestObjectsMap:     make(map[string]int),
		groupKeyInfoCache:        make(map[string]groupKeyInfo),
		commonIdentToColumnIndex: map[string]int{columnAlias: 0},
		typeInfoMap:              make(map[string]typeInfo),
		typesVisited:             newTypeStack(),
		columnAlias:              []string{columnAlias},
		columnIndexRead:          make([]bool, 1),
	}

	for _, value := range columnValues {
		scanContext.rowNum++
		*(scanContext.row[0].(*interface{})) = value

		if _, err := mapRowToSlice(scanContext, "", reflect.ValueOf(dest), nil); err != nil {
			return err
		}
	}

	return nil
}

// https://github.com/go-jet/jet/issues/412
func TestScanToSliceOfScanners(t *testing.T) {
	id1 := uuid.MustParse("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11")
	id2 := uuid.MustParse("b68dbff6-a87d-11e9-a7f2-98ded00c39c8")

	t.Run("uuid", func(t *testing.T) {
		for name, values := range map[string][]interface{}{
			"text as bytes":  {[]byte(id1.String()), []byte(id2.String())}, // lib/pq
			"text as string": {id1.String(), id2.String()},                 // pgx
			"binary":         {id1[:], id2[:]},
			"uuid":           {id1, id2},
		} {
			t.Run(name, func(t *testing.T) {
				var dest []uuid.UUID
				require.NoError(t, scanRows("id", &dest, values...))
				require.Equal(t, []uuid.UUID{id1, id2}, dest)

				var destPtr []*uuid.UUID
				require.NoError(t, scanRows("id", &destPtr, values...))
				require.Equal(t, []*uuid.UUID{&id1, &id2}, destPtr)
			})
		}
	})

	t.Run("NULL is skipped", func(t *testing.T) {
		var dest []uuid.UUID
		require.NoError(t, scanRows("id", &dest, nil, []byte(id1.String()), nil))
		require.Equal(t, []uuid.UUID{id1}, dest)
	})

	t.Run("scan error", func(t *testing.T) {
		var dest []uuid.UUID
		require.EqualError(t, scanRows("id", &dest, int64(1)),
			"can't append int64 to []uuid.UUID slice: Scan: unable to scan type int64 into UUID")
		require.EqualError(t, scanRows("id", &dest, []byte("abcd")),
			"can't append []uint8 to []uuid.UUID slice: Scan: invalid UUID length: 4")
		require.Empty(t, dest)
	})

	t.Run("base type", func(t *testing.T) {
		var dest []upperString
		require.NoError(t, scanRows("name", &dest, []byte("a"), "b"))
		require.Equal(t, []upperString{"UPPER a", "UPPER b"}, dest)
	})

	t.Run("slice type", func(t *testing.T) {
		var dest []scannerBytes
		require.NoError(t, scanRows("name", &dest, []byte("a"), []byte("b")))
		require.Equal(t, []scannerBytes{scannerBytes("scanned a"), scannerBytes("scanned b")}, dest)
	})

	t.Run("struct without exported fields", func(t *testing.T) {
		var dest []opaqueNumber
		require.NoError(t, scanRows("amount", &dest, []byte("1.50"), []byte("2.75")))
		require.Equal(t, []opaqueNumber{{"1.50"}, {"2.75"}}, dest)
	})

	t.Run("struct with exported fields is still mapped by fields", func(t *testing.T) {
		var dest []address
		require.NoError(t, scanRows("address.street", &dest, "First", "Second"))
		require.Equal(t, []address{{"First"}, {"Second"}}, dest)
	})
}
