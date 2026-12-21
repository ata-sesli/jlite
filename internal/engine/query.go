package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
)

// queryRows serves a table query: the rows matching every Where cell (null
// matches NULL) and every Range, in OrderBy then primary-key order (only
// primary-key order without OrderBy), descending with Descending, after the
// cursor After, at most Limit rows and about MaxRequestBytes of cells. The
// applied sequence comes from the same statement, so both share one
// snapshot.
func queryRows(db *zova.DB, t jlite.TableSpec, r jlite.ReadRequest, l jlite.Limits) (result jlite.ReadResult, err error) {
	var conds []string
	var args []any
	for name, raw := range r.Where {
		c, ok := t.Column(name)
		if !ok {
			return result, fmt.Errorf("%w: unknown column %q", jlite.ErrInvalidRequest, name)
		}
		v, err := c.Decode(raw)
		if err != nil {
			return result, err
		}
		if v == nil {
			conds = append(conds, "r."+quoted(name)+" IS NULL")
		} else {
			conds, args = append(conds, "r."+quoted(name)+"=?"), append(args, v)
		}
	}
	for name, b := range r.Range {
		c, ok := t.Column(name)
		if !ok {
			return result, fmt.Errorf("%w: unknown column %q", jlite.ErrInvalidRequest, name)
		}
		for _, bound := range []struct {
			raw json.RawMessage
			op  string
		}{{b.From, ">="}, {b.To, "<"}} {
			if len(bound.raw) == 0 {
				continue
			}
			v, err := c.Decode(bound.raw)
			if err != nil {
				return result, err
			}
			conds, args = append(conds, "r."+quoted(name)+bound.op+"?"), append(args, v)
		}
	}
	keys := make([]string, len(t.PrimaryKey))
	for i, name := range t.PrimaryKey {
		keys[i] = "r." + quoted(name)
	}
	order, err := queryOrder(t, r, keys)
	if err != nil {
		return result, err
	}
	if len(r.After) != 0 {
		cond, after, err := order.after(t, r.After)
		if err != nil {
			return result, err
		}
		conds, args = append(conds, cond), append(args, after...)
	}
	on := "1"
	if len(conds) != 0 {
		on = strings.Join(conds, " AND ")
	}
	args = append(args, int64(r.Limit+1))
	s, err := PrepareSQL(db, rowSelect(t)+on+" WHERE s.singleton=1 ORDER BY "+order.clause+" LIMIT ?", args...)
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	budget := l.MaxRequestBytes - 1024
	for {
		step, err := s.Step()
		if err != nil {
			return result, err
		}
		if step != zova.StepRow {
			break
		}
		seq, err := s.ColumnInt64(0)
		if err != nil {
			return result, err
		}
		result.AppliedSequence, result.Found = uint64(seq), true
		if found, err := s.ColumnInt64(1); err != nil || found == 0 {
			return result, err
		}
		if len(result.Rows) == r.Limit {
			result.More = true
			break
		}
		row := make(map[string]json.RawMessage, len(t.Columns))
		size := 2
		for i, c := range t.Columns {
			if row[c.Name], err = encodeCell(s, i+2, c); err != nil {
				return result, err
			}
			size += len(c.Name) + len(row[c.Name]) + 4
		}
		if budget -= size; budget < 0 && len(result.Rows) != 0 {
			result.More = true
			break
		}
		result.Rows = append(result.Rows, row)
	}
	if !result.Found {
		return result, jlite.ErrIdentityMismatch
	}
	return result, nil
}

// rowOrder is the order of a table query's rows: the optional order
// column, then the primary key, all ascending or all descending.
type rowOrder struct {
	column     *jlite.ColumnSpec
	keys       []string
	descending bool
	clause     string
}

func queryOrder(t jlite.TableSpec, r jlite.ReadRequest, keys []string) (rowOrder, error) {
	o := rowOrder{keys: keys, descending: r.Descending}
	dir := ""
	if r.Descending {
		dir = " DESC"
	}
	terms := make([]string, 0, len(keys)+1)
	if r.OrderBy != "" {
		c, ok := t.Column(r.OrderBy)
		if !ok {
			return o, fmt.Errorf("%w: unknown order column %q", jlite.ErrInvalidRequest, r.OrderBy)
		}
		o.column = &c
		terms = append(terms, "r."+quoted(c.Name)+dir)
	}
	for _, k := range keys {
		terms = append(terms, k+dir)
	}
	o.clause = strings.Join(terms, ",")
	return o, nil
}

// after returns the condition selecting the rows that follow the cursor
// raw, and its arguments. SQLite sorts null first in ascending order and
// last in descending order, and a row-value comparison with null is never
// true, so the order column's comparisons spell out its null cases.
func (o rowOrder) after(t jlite.TableSpec, raw map[string]json.RawMessage) (string, []any, error) {
	key := raw
	var value any
	if o.column != nil && !slices.Contains(t.PrimaryKey, o.column.Name) {
		cell, ok := raw[o.column.Name]
		if !ok {
			return "", nil, fmt.Errorf("%w: After holds the order column %q and the primary key", jlite.ErrInvalidRequest, o.column.Name)
		}
		v, err := o.column.Decode(cell)
		if err != nil {
			return "", nil, err
		}
		value = v
		key = maps.Clone(raw)
		delete(key, o.column.Name)
	}
	pk, err := decodeKey(t, key, "After")
	if err != nil {
		return "", nil, err
	}
	op := ">"
	if o.descending {
		op = "<"
	}
	marks := strings.Repeat(",?", len(pk))[1:]
	beyond := "(" + strings.Join(o.keys, ",") + ")" + op + "(" + marks + ")"
	if o.column == nil {
		return beyond, pk, nil
	}
	if i := slices.Index(t.PrimaryKey, o.column.Name); i >= 0 {
		value = pk[i]
	}
	if value == nil && o.column.NotNull {
		return "", nil, fmt.Errorf("%w: order column %q is null", jlite.ErrInvalidRequest, o.column.Name)
	}
	col := "r." + quoted(o.column.Name)
	switch {
	case value == nil && !o.descending:
		return "(" + col + " IS NULL AND " + beyond + " OR " + col + " IS NOT NULL)", pk, nil
	case value == nil:
		return "(" + col + " IS NULL AND " + beyond + ")", pk, nil
	}
	args := append([]any{value, value}, pk...)
	cond := col + op + "? OR " + col + "=? AND " + beyond
	if o.descending {
		cond += " OR " + col + " IS NULL"
	}
	return "(" + cond + ")", args, nil
}
