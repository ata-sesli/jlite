package engine

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
)

var storeRoles = map[string]zova.StoreRole{"object": zova.StoreRoleObject, "vector": zova.StoreRoleVector, "graph": zova.StoreRoleGraph}

// NamespaceSchema is the schema in force in a namespace's database. The
// assignment holds version 0; the namespace's state holds the current version.
type NamespaceSchema struct {
	jlite.Schema
	// Created lists, from version 1 on, the stores the namespace was
	// created with: the ones its configuration declares.
	Created []jlite.StoreSpec `json:"created_stores,omitempty"`
	// Removed lists the stores RemoveStores removed and none added back
	// since, so a standby fails a read of one instead of waiting for it.
	Removed []jlite.StoreSpec `json:"removed_stores,omitempty"`
	// raw is the stored form the schema was read from or written as.
	raw string
}

// createdStores returns the stores the namespace was created with.
func (s NamespaceSchema) createdStores() []jlite.StoreSpec {
	if s.Version == 0 {
		return s.Stores
	}
	return s.Created
}

// next returns the schema one version after s with stores and tables, in
// its stored form.
func (s NamespaceSchema) next(stores []jlite.StoreSpec, tables []jlite.TableSpec) NamespaceSchema {
	n := NamespaceSchema{Schema: jlite.Schema{Stores: stores, Tables: tables, Version: s.Version + 1}, Created: slices.Clone(s.createdStores())}
	for _, st := range append(slices.Clone(s.Removed), s.Stores...) {
		if !slices.Contains(stores, st) && !slices.Contains(n.Removed, st) {
			n.Removed = append(n.Removed, st)
		}
	}
	data, err := json.Marshal(n)
	if err != nil {
		panic(err) // plain strings and slices always encode
	}
	n.raw = string(data)
	return n
}

// CanonicalSchema is persisted in the namespace and compared on reopen.
func CanonicalSchema(s jlite.Schema) string {
	data, err := json.Marshal(s)
	if err != nil {
		panic(err) // plain strings and slices always encode
	}
	return string(data)
}

// notNull reports whether the column is declared NOT NULL.
func notNull(t jlite.TableSpec, c jlite.ColumnSpec) bool { return c.NotNull || t.InKey(c.Name) }

// hasRenames reports whether the table or any of its columns names a former
// name, and storedTable returns the table without those names.
func hasRenames(t jlite.TableSpec) bool {
	return t.From != "" && t.From != t.Name || slices.ContainsFunc(t.Columns, func(c jlite.ColumnSpec) bool { return c.From != "" && c.From != c.Name })
}

func storedTable(t jlite.TableSpec) jlite.TableSpec {
	t.From, t.Columns = "", slices.Clone(t.Columns)
	for i := range t.Columns {
		t.Columns[i].From = ""
	}
	return t
}

func quoted(name string) string { return `"` + name + `"` }

func tableDDL(t jlite.TableSpec) string {
	var b strings.Builder
	b.WriteString("CREATE TABLE " + quoted(t.Name) + " (")
	for _, c := range t.Columns {
		b.WriteString(quoted(c.Name) + " " + strings.ToUpper(c.Type))
		if notNull(t, c) {
			b.WriteString(" NOT NULL")
		}
		b.WriteString(", ")
	}
	key := make([]string, len(t.PrimaryKey))
	for i, c := range t.PrimaryKey {
		key[i] = quoted(c)
	}
	b.WriteString("PRIMARY KEY(" + strings.Join(key, ",") + "))")
	return b.String()
}

// StoreSchema is the SQL schema Zova gives a bound store member.
func StoreSchema(s jlite.StoreSpec) string {
	if s.Name == zova.DefaultStoreName {
		return s.Role + "_store"
	}
	return s.Role + "_store_" + s.Name
}

// StorePath places the file of a store that schema version adds beside the
// main member, recorded absolute. The version keeps a store that is removed
// and added back from reusing its file's name: a Zova handle that missed
// both changes compares names, and would go on with the removed file.
func StorePath(main string, s jlite.StoreSpec, version uint64) string {
	return fmt.Sprintf("%s.%s.%s.%d.zova", strings.TrimSuffix(main, filepath.Ext(main)), s.Role, s.Name, version)
}

// memberBookkeeping creates a store member's own request results and
// progress, so writers of different members share no rows.
func memberBookkeeping(schema string) string {
	return fmt.Sprintf(`CREATE TABLE %[1]s.jlite_progress (singleton INTEGER PRIMARY KEY CHECK(singleton=1), sequence INTEGER NOT NULL CHECK(sequence>=0));
INSERT INTO %[1]s.jlite_progress VALUES(1,0);
CREATE TABLE %[1]s.jlite_requests (request_id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, sequence INTEGER NOT NULL CHECK(sequence>0));
CREATE INDEX %[1]s.jlite_requests_sequence ON jlite_requests(sequence);`, schema)
}

// keyClause returns the WHERE clause and arguments selecting one row.
func keyClause(t jlite.TableSpec, cells map[string]any) (string, []any) {
	parts := make([]string, len(t.PrimaryKey))
	args := make([]any, len(t.PrimaryKey))
	for i, c := range t.PrimaryKey {
		parts[i], args[i] = quoted(c)+"=?", cells[c]
	}
	return strings.Join(parts, " AND "), args
}

// applyRow applies one relational mutation. ErrRowExists and ErrRowNotFound
// reject only the request; every other error is a storage failure.
func (s NamespaceSchema) applyRow(w *Writer, m jlite.Mutation) error {
	t, cells, err := s.CheckRow(m)
	if err != nil {
		return err
	}
	where, keyArgs := keyClause(t, cells)
	if m.Operation == jlite.Delete {
		return w.exec("DELETE FROM "+quoted(t.Name)+" WHERE "+where, keyArgs...)
	}
	found, err := w.exists("SELECT 1 FROM "+quoted(t.Name)+" WHERE "+where, keyArgs...)
	if err != nil {
		return err
	}
	switch {
	case found && m.Operation == jlite.Insert:
		return jlite.ErrRowExists
	case !found && m.Operation == jlite.Update:
		return jlite.ErrRowNotFound
	case !found:
		if err := t.Complete(cells); err != nil {
			return err
		}
		var names, marks []string
		var args []any
		for _, c := range t.Columns {
			if v, ok := cells[c.Name]; ok {
				names, marks, args = append(names, quoted(c.Name)), append(marks, "?"), append(args, v)
			}
		}
		return w.exec("INSERT INTO "+quoted(t.Name)+"("+strings.Join(names, ",")+") VALUES("+strings.Join(marks, ",")+")", args...)
	}
	var sets []string
	var args []any
	for _, c := range t.Columns {
		if v, ok := cells[c.Name]; ok && !t.InKey(c.Name) {
			sets, args = append(sets, quoted(c.Name)+"=?"), append(args, v)
		}
	}
	if len(sets) == 0 {
		return nil // an upsert of only the key leaves an existing row as it is
	}
	return w.exec("UPDATE "+quoted(t.Name)+" SET "+strings.Join(sets, ",")+" WHERE "+where, append(args, keyArgs...)...)
}

// readRow reads one row by primary key and the applied sequence in one
// statement, so both come from the same snapshot.
func readRow(db *zova.DB, t jlite.TableSpec, r jlite.ReadRequest) (result jlite.ReadResult, err error) {
	key, err := decodeKey(t, r.PrimaryKey, "PrimaryKey")
	if err != nil {
		return result, err
	}
	parts := make([]string, len(t.PrimaryKey))
	for i, c := range t.PrimaryKey {
		parts[i] = "r." + quoted(c) + "=?"
	}
	s, err := PrepareSQL(db, rowSelect(t)+strings.Join(parts, " AND ")+" WHERE s.singleton=1", key...)
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil {
		return result, err
	}
	if step != zova.StepRow {
		return result, jlite.ErrIdentityMismatch
	}
	seq, err := s.ColumnInt64(0)
	if err != nil {
		return result, err
	}
	found, err := s.ColumnInt64(1)
	if err != nil {
		return result, err
	}
	result.AppliedSequence, result.Found = uint64(seq), found == 1
	if !result.Found {
		return result, nil
	}
	result.Row = make(map[string]json.RawMessage, len(t.Columns))
	for i, c := range t.Columns {
		if result.Row[c.Name], err = encodeCell(s, i+2, c); err != nil {
			return result, err
		}
	}
	return result, nil
}

// rowSelect starts a statement that reads the applied sequence and rows of t
// in one snapshot: column 0 is the sequence, column 1 whether a row joined,
// and the table's columns follow. The caller appends the join condition.
func rowSelect(t jlite.TableSpec) string {
	cols := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		cols[i] = "r." + quoted(c.Name)
	}
	return "SELECT s.sequence,r." + quoted(t.PrimaryKey[0]) + " IS NOT NULL," + strings.Join(cols, ",") +
		" FROM jlite_state s LEFT JOIN " + quoted(t.Name) + " r ON "
}

// decodeKey decodes a complete primary key of t in key order. field names
// the request field in errors.
func decodeKey(t jlite.TableSpec, raw map[string]json.RawMessage, field string) ([]any, error) {
	if len(raw) != len(t.PrimaryKey) {
		return nil, fmt.Errorf("%w: %s holds the complete primary key", jlite.ErrInvalidRequest, field)
	}
	key := make([]any, len(t.PrimaryKey))
	for i, name := range t.PrimaryKey {
		cell, ok := raw[name]
		if !ok {
			return nil, fmt.Errorf("%w: %s holds the complete primary key", jlite.ErrInvalidRequest, field)
		}
		c, _ := t.Column(name)
		v, err := c.Decode(cell)
		if err != nil {
			return nil, err
		}
		if v == nil {
			return nil, fmt.Errorf("%w: key column %q is null", jlite.ErrInvalidRequest, name)
		}
		key[i] = v
	}
	return key, nil
}

func encodeCell(s *zova.Stmt, i int, c jlite.ColumnSpec) (json.RawMessage, error) {
	kind, err := s.ColumnType(i)
	if err != nil || kind == zova.ColumnNull {
		return json.RawMessage("null"), err
	}
	switch c.Type {
	case "integer":
		v, err := s.ColumnInt64(i)
		return json.RawMessage(strconv.FormatInt(v, 10)), err
	case "real":
		v, err := s.ColumnFloat64(i)
		if err != nil {
			return nil, err
		}
		return json.Marshal(v)
	case "text":
		v, _, err := s.ColumnText(i)
		if err != nil {
			return nil, err
		}
		return json.Marshal(v)
	}
	v, _, err := s.ColumnBlob(i)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(`"` + base64.StdEncoding.EncodeToString(v) + `"`), nil
}
