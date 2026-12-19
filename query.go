package jlite

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

// maxQueryRows bounds the rows of one query page.
const maxQueryRows = 1000

// queryRows serves a table query: the rows matching every Where cell (null
// matches NULL), in primary-key order after the key After, at most Limit
// rows and about MaxRequestBytes of cells. The applied sequence comes from
// the same statement, so both share one snapshot.
func queryRows(db *zova.DB, t TableSpec, r ReadRequest, l Limits) (result ReadResult, err error) {
	var conds []string
	var args []any
	for name, raw := range r.Where {
		c, ok := t.column(name)
		if !ok {
			return result, fmt.Errorf("%w: unknown column %q", ErrInvalidRequest, name)
		}
		v, err := decodeCell(c, raw)
		if err != nil {
			return result, err
		}
		if v == nil {
			conds = append(conds, "r."+quoted(name)+" IS NULL")
		} else {
			conds, args = append(conds, "r."+quoted(name)+"=?"), append(args, v)
		}
	}
	keys := make([]string, len(t.PrimaryKey))
	for i, name := range t.PrimaryKey {
		keys[i] = "r." + quoted(name)
	}
	if len(r.After) != 0 {
		if len(r.After) != len(t.PrimaryKey) {
			return result, fmt.Errorf("%w: After holds the complete primary key", ErrInvalidRequest)
		}
		marks := make([]string, len(t.PrimaryKey))
		for i, name := range t.PrimaryKey {
			c, _ := t.column(name)
			raw, ok := r.After[name]
			if !ok {
				return result, fmt.Errorf("%w: After holds the complete primary key", ErrInvalidRequest)
			}
			v, err := decodeCell(c, raw)
			if err != nil {
				return result, err
			}
			if v == nil {
				return result, fmt.Errorf("%w: key column %q is null", ErrInvalidRequest, name)
			}
			marks[i], args = "?", append(args, v)
		}
		conds = append(conds, "("+strings.Join(keys, ",")+")>("+strings.Join(marks, ",")+")")
	}
	on := "1"
	if len(conds) != 0 {
		on = strings.Join(conds, " AND ")
	}
	cols := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		cols[i] = "r." + quoted(c.Name)
	}
	args = append(args, int64(r.Limit+1))
	s, err := prepareSQL(db, "SELECT s.sequence,"+keys[0]+" IS NOT NULL,"+strings.Join(cols, ",")+
		" FROM jlite_state s LEFT JOIN "+quoted(t.Name)+" r ON "+on+" WHERE s.singleton=1 ORDER BY "+strings.Join(keys, ",")+" LIMIT ?", args...)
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
		return result, ErrIdentityMismatch
	}
	return result, nil
}
