package engine

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
)

// IndexStatement validates s against schema and returns its CREATE INDEX
// statement.
func IndexStatement(s jlite.IndexSpec, schema NamespaceSchema) (string, error) {
	t, ok := schema.Table(s.Table)
	if !ok || !jlite.ValidIdentifier(s.Name, 63) || jlite.ReservedName(s.Name) || len(s.Columns) == 0 || len(s.Columns) > jlite.MaxColumns {
		return "", fmt.Errorf("%w: invalid index %q", jlite.ErrInvalidRequest, s.Name)
	}
	columns := make([]string, len(s.Columns))
	for i, c := range s.Columns {
		if _, ok := t.Column(c); !ok || slices.Contains(s.Columns[:i], c) {
			return "", fmt.Errorf("%w: invalid column %q of index %q", jlite.ErrInvalidRequest, c, s.Name)
		}
		columns[i] = quoted(c)
	}
	kind := "INDEX"
	if s.Unique {
		kind = "UNIQUE INDEX"
	}
	return "CREATE " + kind + " " + quoted(s.Name) + " ON " + quoted(t.Name) + " (" + strings.Join(columns, ", ") + ")", nil
}

// IndexSQL returns the stored statement of the named index.
func IndexSQL(db *zova.DB, name string) (sql string, found bool, err error) {
	s, err := PrepareSQL(db, "SELECT sql FROM sqlite_schema WHERE type='index' AND name=? AND sql IS NOT NULL", name)
	if err != nil {
		return "", false, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil || step != zova.StepRow {
		return "", false, err
	}
	sql, _, err = s.ColumnText(0)
	return sql, err == nil, err
}
