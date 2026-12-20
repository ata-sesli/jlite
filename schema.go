package jlite

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

var (
	// ErrRowExists rejects an insert whose primary key is already present.
	ErrRowExists = errors.New("row already exists")
	// ErrRowNotFound rejects an update of a missing row.
	ErrRowNotFound = errors.New("row not found")
)

const maxTables = 64

// MaxColumns bounds the columns of one table.
const MaxColumns = 64

// StoreSpec names one bound store of a namespace. Stores are bound when the
// namespace is created or by Runtime.AddStores, and never removed.
type StoreSpec struct {
	Role string `json:"role"` // object, vector or graph
	Name string `json:"name"`
}

// TableSpec declares one relational table in the namespace's main member.
// The configuration declares the tables a namespace is created with;
// Runtime.ChangeSchema changes them later.
type TableSpec struct {
	Name       string       `json:"name"`
	Columns    []ColumnSpec `json:"columns"`
	PrimaryKey []string     `json:"primary_key"`
	// From names the table this one had before a ChangeSchema call that
	// renames it. Only ChangeSchema reads it; the schema never stores it.
	From string `json:"from,omitempty"`
}

// ColumnSpec declares a column. Type is integer, real, text or blob.
// Primary-key columns are always NOT NULL.
type ColumnSpec struct {
	Name    string `json:"name"`
	Type    string `json:"type"`
	NotNull bool   `json:"not_null,omitempty"`
	// From names the column this one had before a ChangeSchema call that
	// renames it. Only ChangeSchema reads it; the schema never stores it.
	From string `json:"from,omitempty"`
}

// Schema returns the schema the namespace is created with, version 0.
func (a Assignment) Schema() Schema {
	return Schema{Stores: a.Stores, Tables: a.Tables}
}

// ValidIdentifier reports whether name is a lowercase SQL identifier of at
// most limit bytes: a letter, then letters, digits and underscores.
func ValidIdentifier(name string, limit int) bool {
	if len(name) == 0 || len(name) > limit || name[0] < 'a' || name[0] > 'z' {
		return false
	}
	for i := range len(name) {
		b := name[i]
		if !(b >= 'a' && b <= 'z' || b >= '0' && b <= '9' || b == '_') {
			return false
		}
	}
	return true
}

// ReservedName reports a table or index name that jlite, Zova or SQLite
// keeps for itself.
func ReservedName(name string) bool {
	return strings.HasPrefix(name, "jlite_") || strings.HasPrefix(name, "zova") || strings.HasPrefix(name, "sqlite")
}

// validRole reports whether role names a store role: object, vector or graph.
func validRole(role string) bool {
	return role == "object" || role == "vector" || role == "graph"
}

// Validate checks the schema's stores, tables, columns and indexes.
func (s Schema) Validate() error {
	if len(s.Stores) > 30 {
		return fmt.Errorf("%w: at most 30 stores", ErrInvalidConfig)
	}
	stores := make(map[StoreSpec]bool)
	for _, st := range s.Stores {
		if !validRole(st.Role) || !ValidIdentifier(st.Name, 32) || stores[st] {
			return fmt.Errorf("%w: invalid or duplicate store %+v", ErrInvalidConfig, st)
		}
		stores[st] = true
	}
	if len(s.Tables) > maxTables {
		return fmt.Errorf("%w: at most %d tables", ErrInvalidConfig, maxTables)
	}
	tables := make(map[string]bool)
	for _, t := range s.Tables {
		if !ValidIdentifier(t.Name, 63) || ReservedName(t.Name) || tables[t.Name] || len(t.Columns) == 0 || len(t.Columns) > MaxColumns || len(t.PrimaryKey) == 0 {
			return fmt.Errorf("%w: invalid table %q", ErrInvalidConfig, t.Name)
		}
		tables[t.Name] = true
		if t.From != "" && !ValidIdentifier(t.From, 63) {
			return fmt.Errorf("%w: invalid former name of %q", ErrInvalidConfig, t.Name)
		}
		columns := make(map[string]bool)
		for _, c := range t.Columns {
			if !ValidIdentifier(c.Name, 63) || columns[c.Name] || c.Type != "integer" && c.Type != "real" && c.Type != "text" && c.Type != "blob" ||
				c.From != "" && !ValidIdentifier(c.From, 63) {
				return fmt.Errorf("%w: invalid column %q.%q", ErrInvalidConfig, t.Name, c.Name)
			}
			columns[c.Name] = true
		}
		key := make(map[string]bool)
		for _, c := range t.PrimaryKey {
			if !columns[c] || key[c] {
				return fmt.Errorf("%w: invalid primary key of %q", ErrInvalidConfig, t.Name)
			}
			key[c] = true
		}
	}
	return nil
}

// Table returns the named table.
func (s Schema) Table(name string) (TableSpec, bool) {
	for _, t := range s.Tables {
		if t.Name == name {
			return t, true
		}
	}
	return TableSpec{}, false
}

// Column returns the named column.
func (t TableSpec) Column(name string) (ColumnSpec, bool) {
	for _, c := range t.Columns {
		if c.Name == name {
			return c, true
		}
	}
	return ColumnSpec{}, false
}

// InKey reports whether the named column is part of the primary key.
func (t TableSpec) InKey(name string) bool {
	for _, c := range t.PrimaryKey {
		if c == name {
			return true
		}
	}
	return false
}

// Decode converts one JSON cell to the column's SQL value.
func (c ColumnSpec) Decode(raw json.RawMessage) (any, error) {
	raw = bytes.TrimSpace(raw)
	if string(raw) == "null" {
		return nil, nil
	}
	bad := fmt.Errorf("%w: column %q expects %s", ErrInvalidRequest, c.Name, c.Type)
	switch c.Type {
	case "integer":
		v, err := strconv.ParseInt(string(raw), 10, 64)
		if err != nil {
			return nil, bad
		}
		return v, nil
	case "real":
		var v float64
		if raw[0] == '"' || json.Unmarshal(raw, &v) != nil || math.IsInf(v, 0) || math.IsNaN(v) {
			return nil, bad
		}
		return v, nil
	case "text":
		var v string
		if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &v) != nil || strings.ContainsRune(v, 0) {
			return nil, bad
		}
		return v, nil
	case "blob":
		var v []byte
		if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &v) != nil {
			return nil, bad
		}
		if v == nil {
			v = []byte{}
		}
		return v, nil
	}
	return nil, bad
}

// CheckRow validates a relational mutation's cells against its table.
// Insert needs every NOT NULL column, and so does an upsert that inserts;
// update needs at least one column outside the key; delete carries only the
// key.
func (s Schema) CheckRow(m Mutation) (TableSpec, map[string]any, error) {
	t, ok := s.Table(m.Table)
	if !ok {
		return t, nil, fmt.Errorf("%w: unknown table %q", ErrInvalidRequest, m.Table)
	}
	cells := make(map[string]any, len(m.Row))
	for name, raw := range m.Row {
		c, ok := t.Column(name)
		if !ok {
			return t, nil, fmt.Errorf("%w: unknown column %q", ErrInvalidRequest, name)
		}
		v, err := c.Decode(raw)
		if err != nil {
			return t, nil, err
		}
		if v == nil && (c.NotNull || t.InKey(name)) {
			return t, nil, fmt.Errorf("%w: column %q is NOT NULL", ErrInvalidRequest, name)
		}
		if m.Operation == Delete && !t.InKey(name) {
			return t, nil, fmt.Errorf("%w: delete takes only key columns", ErrInvalidRequest)
		}
		cells[name] = v
	}
	for _, c := range t.PrimaryKey {
		if _, ok := cells[c]; !ok {
			return t, nil, fmt.Errorf("%w: missing key column %q", ErrInvalidRequest, c)
		}
	}
	switch m.Operation {
	case Insert:
		if err := t.Complete(cells); err != nil {
			return t, nil, err
		}
	case Update:
		if len(cells) == len(t.PrimaryKey) {
			return t, nil, fmt.Errorf("%w: update sets no column", ErrInvalidRequest)
		}
	}
	return t, cells, nil
}

// Complete checks that cells hold every NOT NULL column.
func (t TableSpec) Complete(cells map[string]any) error {
	for _, c := range t.Columns {
		if _, ok := cells[c.Name]; c.NotNull && !ok {
			return fmt.Errorf("%w: missing NOT NULL column %q", ErrInvalidRequest, c.Name)
		}
	}
	return nil
}

// CheckMutations checks each relational mutation in ms against the schema.
func (s Schema) CheckMutations(ms []Mutation) error {
	for _, m := range ms {
		if m.Table == "" {
			continue
		}
		if _, _, err := s.CheckRow(m); err != nil {
			return err
		}
	}
	return nil
}
