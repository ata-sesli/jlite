package engine

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
)

// ParseSchema decodes a schema from its stored form.
func ParseSchema(raw string) (s NamespaceSchema, err error) {
	if err = json.Unmarshal([]byte(raw), &s); err != nil {
		return s, fmt.Errorf("%w: stored schema: %v", jlite.ErrIdentityMismatch, err)
	}
	s.raw = raw
	return s, nil
}

// tableChange turns one existing table into its successor.
type tableChange struct {
	from, to jlite.TableSpec
	// sources names, for each column of to, the column of from it keeps,
	// or "" for a new column.
	sources []string
	// rebuild copies the rows into a new table; otherwise columns are
	// renamed and appended in place.
	rebuild bool
}

// columnsRenamed reports whether a kept column changes its name.
func (c tableChange) columnsRenamed() bool {
	for i, src := range c.sources {
		if src != "" && src != c.to.Columns[i].Name {
			return true
		}
	}
	return false
}

// reshaped reports whether the table's name or the shape of its rows
// changes, beyond nullable columns appended in place.
func (c tableChange) reshaped() bool {
	return c.rebuild || c.from.Name != c.to.Name || c.columnsRenamed()
}

// schemaPlan is a schema change: tables dropped, kept and created.
type schemaPlan struct {
	drop   []string
	keep   []tableChange
	create []jlite.TableSpec
}

// transition plans the change from from to s. A table or column continues
// the one of its name, or the one its From names; every other table and
// column of from is dropped. Stores never change.
func (s NamespaceSchema) transition(from NamespaceSchema) (plan schemaPlan, err error) {
	if err = s.Validate(); err != nil {
		return plan, fmt.Errorf("%w: %w", jlite.ErrInvalidRequest, err)
	}
	if !slices.Equal(s.Stores, from.Stores) {
		return plan, fmt.Errorf("%w: stores cannot change", jlite.ErrSchemaConflict)
	}
	claimed := make(map[string]bool, len(from.Tables))
	for _, t := range s.Tables {
		source := cmp.Or(t.From, t.Name)
		old, ok := from.Table(source)
		switch {
		case !ok && t.From != "":
			return plan, fmt.Errorf("%w: %q renames %q, which does not exist", jlite.ErrSchemaConflict, t.Name, t.From)
		case !ok:
			plan.create = append(plan.create, storedTable(t))
			continue
		case claimed[source]:
			return plan, fmt.Errorf("%w: two tables continue %q", jlite.ErrSchemaConflict, source)
		}
		claimed[source] = true
		c, err := changeFrom(t, old)
		if err != nil {
			return plan, err
		}
		plan.keep = append(plan.keep, c)
	}
	for _, old := range from.Tables {
		if !claimed[old.Name] {
			plan.drop = append(plan.drop, old.Name)
		}
	}
	return plan, nil
}

// changeFrom plans how old becomes t. Columns appended to old, nullable,
// with old's columns, types and key unchanged up to renames, change in
// place; anything else rebuilds the table.
func changeFrom(t, old jlite.TableSpec) (tableChange, error) {
	c := tableChange{from: old, to: storedTable(t), sources: make([]string, len(t.Columns))}
	used := make(map[string]bool, len(old.Columns))
	for i, col := range t.Columns {
		source := cmp.Or(col.From, col.Name)
		if _, ok := old.Column(source); !ok {
			if col.From != "" {
				return c, fmt.Errorf("%w: %q.%q renames %q, which does not exist", jlite.ErrSchemaConflict, t.Name, col.Name, col.From)
			}
			continue
		}
		if used[source] {
			return c, fmt.Errorf("%w: two columns of %q continue %q", jlite.ErrSchemaConflict, t.Name, source)
		}
		used[source], c.sources[i] = true, source
	}
	c.rebuild = len(t.Columns) < len(old.Columns) || len(t.PrimaryKey) != len(old.PrimaryKey)
	for i, col := range t.Columns {
		if c.rebuild {
			break
		}
		if i >= len(old.Columns) {
			c.rebuild = notNull(t, col)
			continue
		}
		o := old.Columns[i]
		c.rebuild = c.sources[i] != o.Name || col.Type != o.Type || notNull(t, col) != notNull(old, o)
	}
	for i, key := range t.PrimaryKey {
		if c.rebuild {
			break
		}
		at := slices.IndexFunc(t.Columns, func(col jlite.ColumnSpec) bool { return col.Name == key })
		c.rebuild = c.sources[at] != old.PrimaryKey[i]
	}
	return c, nil
}

// untracked lists the old names of the tracked tables the plan drops or
// reshapes: their native history would be orphaned or describe rows of
// another shape. The change publisher tracks them again, by their new
// names, with a reset.
func (p schemaPlan) untracked(db *zova.DB) ([]string, error) {
	names := slices.Clone(p.drop)
	for _, c := range p.keep {
		if c.reshaped() {
			names = append(names, c.from.Name)
		}
	}
	var tracked []string
	for _, name := range names {
		_, err := db.TrackingStatus(name, false)
		switch ZovaStatus(err) {
		case zova.StatusOK:
			if err != nil {
				return nil, err
			}
			tracked = append(tracked, name)
		case zova.StatusTrackingNotTracked:
		default:
			return nil, err
		}
	}
	return tracked, nil
}

// checkBuilds refuses to reshape or drop a table with an unfinished index
// build: the build names the table and its columns.
func (p schemaPlan) checkBuilds(db *zova.DB) error {
	builds, err := db.IndexBuilds()
	if err != nil {
		return err
	}
	for _, b := range builds {
		affected := slices.Contains(p.drop, b.Table) || slices.ContainsFunc(p.keep, func(c tableChange) bool {
			return c.from.Name == b.Table && c.reshaped()
		})
		if affected {
			return fmt.Errorf("%w: index build %q on %q is unfinished; finish or cancel it first", jlite.ErrSchemaConflict, b.Name, b.Table)
		}
	}
	return nil
}

// applyPlan runs the plan's statements in the caller's transaction. Renames
// pass through temporary names, so names can swap.
func applyPlan(db *zova.DB, plan schemaPlan) error {
	var ddl []string
	for _, name := range plan.drop {
		ddl = append(ddl, "DROP TABLE "+quoted(name))
	}
	var moved []int
	for i, c := range plan.keep {
		if c.from.Name != c.to.Name {
			moved = append(moved, i)
			ddl = append(ddl, "ALTER TABLE "+quoted(c.from.Name)+" RENAME TO "+quoted(fmt.Sprintf("jlite_table_%d", i)))
		}
	}
	for _, i := range moved {
		ddl = append(ddl, "ALTER TABLE "+quoted(fmt.Sprintf("jlite_table_%d", i))+" RENAME TO "+quoted(plan.keep[i].to.Name))
	}
	for _, statement := range ddl {
		if err := db.Exec(statement); err != nil {
			return err
		}
	}
	for _, c := range plan.keep {
		var err error
		if c.rebuild {
			err = rebuildTable(db, c)
		} else {
			err = alterTable(db, c)
		}
		if err != nil {
			return err
		}
	}
	for _, t := range plan.create {
		if err := db.Exec(tableDDL(t)); err != nil {
			return err
		}
	}
	return nil
}

// alterTable renames columns and appends new ones in place.
func alterTable(db *zova.DB, c tableChange) error {
	table := quoted(c.to.Name)
	var ddl []string
	if c.columnsRenamed() {
		for i, src := range c.sources {
			if src != "" {
				ddl = append(ddl, "ALTER TABLE "+table+" RENAME COLUMN "+quoted(src)+" TO "+quoted(fmt.Sprintf("jlite_column_%d", i)))
			}
		}
		for i, src := range c.sources {
			if src != "" {
				ddl = append(ddl, "ALTER TABLE "+table+" RENAME COLUMN "+quoted(fmt.Sprintf("jlite_column_%d", i))+" TO "+quoted(c.to.Columns[i].Name))
			}
		}
	}
	for i, col := range c.to.Columns {
		if c.sources[i] == "" {
			ddl = append(ddl, "ALTER TABLE "+table+" ADD COLUMN "+quoted(col.Name)+" "+strings.ToUpper(col.Type))
		}
	}
	for _, statement := range ddl {
		if err := db.Exec(statement); err != nil {
			return err
		}
	}
	return nil
}

// rebuildTable copies the table, already under its new name, into a table
// of the new shape, replaces it, and recreates its indexes whose columns
// all remain.
func rebuildTable(db *zova.DB, c tableChange) error {
	indexes, err := tableIndexes(db, c.to.Name)
	if err != nil {
		return err
	}
	// A new key column has no value for the rows the table holds.
	for _, key := range c.to.PrimaryKey {
		if c.sources[slices.IndexFunc(c.to.Columns, func(col jlite.ColumnSpec) bool { return col.Name == key })] != "" {
			continue
		}
		var rows bool
		if rows, err = Exists(db, "SELECT 1 FROM "+quoted(c.to.Name)+" LIMIT 1"); err != nil {
			return err
		}
		if rows {
			return fmt.Errorf("%w: new key column %q.%q has no value for existing rows", jlite.ErrSchemaConflict, c.to.Name, key)
		}
		break
	}
	var columns, values []string
	for i, col := range c.to.Columns {
		src := c.sources[i]
		if src == "" {
			continue
		}
		old, _ := c.from.Column(src)
		value := quoted(src)
		if old.Type != col.Type {
			// A value must survive the conversion and the way back.
			kind := strings.ToUpper(col.Type)
			var lost bool
			lost, err = Exists(db, "SELECT 1 FROM "+quoted(c.to.Name)+" WHERE "+value+" IS NOT NULL AND CAST(CAST("+value+" AS "+kind+") AS "+strings.ToUpper(old.Type)+") IS NOT "+value+" LIMIT 1")
			if err != nil {
				return err
			}
			if lost {
				return fmt.Errorf("%w: values of %q.%q do not convert to %s", jlite.ErrSchemaConflict, c.to.Name, col.Name, col.Type)
			}
			value = "CAST(" + value + " AS " + kind + ")"
		}
		columns, values = append(columns, quoted(col.Name)), append(values, value)
	}
	next := c.to
	next.Name = "jlite_rebuild"
	if err = db.Exec(tableDDL(next)); err != nil {
		return err
	}
	// With no column kept, no key column is either, so the table is empty.
	if len(columns) != 0 {
		err = db.Exec("INSERT INTO jlite_rebuild (" + strings.Join(columns, ",") + ") SELECT " + strings.Join(values, ",") + " FROM " + quoted(c.to.Name))
	}
	if ZovaStatus(err) == zova.StatusConstraint {
		return fmt.Errorf("%w: rows of %q do not fit its new columns or key: %w", jlite.ErrSchemaConflict, c.to.Name, err)
	}
	if err != nil {
		return err
	}
	if err = db.Exec("DROP TABLE " + quoted(c.to.Name)); err == nil {
		err = db.Exec("ALTER TABLE jlite_rebuild RENAME TO " + quoted(c.to.Name))
	}
	if err != nil {
		return err
	}
	target := NamespaceSchema{Schema: jlite.Schema{Tables: []jlite.TableSpec{c.to}}}
	for _, x := range indexes {
		kept := true
		for i, col := range x.Columns {
			at := slices.Index(c.sources, col)
			if kept = at >= 0; !kept {
				break
			}
			x.Columns[i] = c.to.Columns[at].Name
		}
		if !kept {
			continue
		}
		x.Table = c.to.Name
		statement, err := IndexStatement(x, target)
		if err == nil {
			err = db.Exec(statement)
		}
		if ZovaStatus(err) == zova.StatusConstraint {
			return fmt.Errorf("%w: rows of %q break unique index %q: %w", jlite.ErrSchemaConflict, c.to.Name, x.Name, err)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// tableIndexes lists a table's declared indexes and their columns.
func tableIndexes(db *zova.DB, table string) (out []jlite.IndexSpec, err error) {
	s, err := PrepareSQL(db, "SELECT name, sql FROM sqlite_schema WHERE type='index' AND tbl_name=? AND sql IS NOT NULL ORDER BY name", table)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	for {
		step, err := s.Step()
		if err != nil {
			return nil, err
		}
		if step != zova.StepRow {
			break
		}
		var x jlite.IndexSpec
		var statement string
		if x.Name, _, err = s.ColumnText(0); err == nil {
			statement, _, err = s.ColumnText(1)
		}
		if err != nil {
			return nil, err
		}
		x.Unique = strings.HasPrefix(statement, "CREATE UNIQUE INDEX")
		out = append(out, x)
	}
	for i := range out {
		if out[i].Columns, err = indexColumns(db, out[i].Name); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func indexColumns(db *zova.DB, index string) (columns []string, err error) {
	s, err := PrepareSQL(db, "SELECT name FROM pragma_index_info(?) ORDER BY seqno", index)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	for {
		step, err := s.Step()
		if err != nil {
			return nil, err
		}
		if step != zova.StepRow {
			return columns, nil
		}
		name, _, err := s.ColumnText(0)
		if err != nil {
			return nil, err
		}
		columns = append(columns, name)
	}
}

// Exists reports whether the query returns a row.
func Exists(db *zova.DB, query string, args ...any) (found bool, err error) {
	s, err := PrepareSQL(db, query, args...)
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	return step == zova.StepRow, err
}

// SelectInt returns the first column of the query's first row; found is
// false when it returns no row.
func SelectInt(db *zova.DB, query string, args ...any) (value int64, found bool, err error) {
	s, err := PrepareSQL(db, query, args...)
	if err != nil {
		return 0, false, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	return scanInt(s)
}

// scanInt reads the first column of a statement's first row as SelectInt does.
func scanInt(s *zova.Stmt) (value int64, found bool, err error) {
	step, err := s.Step()
	if err != nil || step != zova.StepRow {
		return 0, false, err
	}
	value, err = s.ColumnInt64(0)
	return value, err == nil, err
}
