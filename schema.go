package jlite

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

var (
	// ErrRowExists rejects an insert whose primary key is already present.
	ErrRowExists = errors.New("row already exists")
	// ErrRowNotFound rejects an update of a missing row.
	ErrRowNotFound = errors.New("row not found")
)

const (
	maxTables  = 64
	maxColumns = 64
)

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

var storeRoles = map[string]zova.StoreRole{"object": zova.StoreRoleObject, "vector": zova.StoreRoleVector, "graph": zova.StoreRoleGraph}

// namespaceSchema is a namespace's stores and tables. The assignment holds
// version 0, the schema the namespace is created with; the namespace's state
// holds the current version.
type namespaceSchema struct {
	Stores  []StoreSpec `json:"stores,omitempty"`
	Tables  []TableSpec `json:"tables,omitempty"`
	Version uint64      `json:"version,omitempty"`
	// raw is the stored form the schema was read from or written as.
	raw string
}

func (a Assignment) schema() namespaceSchema {
	return namespaceSchema{Stores: a.Stores, Tables: a.Tables}
}

// canonical is persisted in the namespace and compared on reopen.
func (s namespaceSchema) canonical() string {
	data, err := json.Marshal(s)
	if err != nil {
		panic(err) // plain strings and slices always encode
	}
	return string(data)
}

func validIdentifier(name string, limit int) bool {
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

// reservedName reports a table or index name that jlite, Zova or SQLite
// keeps for itself.
func reservedName(name string) bool {
	return strings.HasPrefix(name, "jlite_") || strings.HasPrefix(name, "zova") || strings.HasPrefix(name, "sqlite")
}

func (s namespaceSchema) validate() error {
	if len(s.Stores) > 30 {
		return fmt.Errorf("%w: at most 30 stores", ErrInvalidConfig)
	}
	stores := make(map[StoreSpec]bool)
	for _, st := range s.Stores {
		if _, ok := storeRoles[st.Role]; !ok || !validIdentifier(st.Name, 32) || stores[st] {
			return fmt.Errorf("%w: invalid or duplicate store %+v", ErrInvalidConfig, st)
		}
		stores[st] = true
	}
	if len(s.Tables) > maxTables {
		return fmt.Errorf("%w: at most %d tables", ErrInvalidConfig, maxTables)
	}
	tables := make(map[string]bool)
	for _, t := range s.Tables {
		if !validIdentifier(t.Name, 63) || reservedName(t.Name) || tables[t.Name] || len(t.Columns) == 0 || len(t.Columns) > maxColumns || len(t.PrimaryKey) == 0 {
			return fmt.Errorf("%w: invalid table %q", ErrInvalidConfig, t.Name)
		}
		tables[t.Name] = true
		if t.From != "" && !validIdentifier(t.From, 63) {
			return fmt.Errorf("%w: invalid former name of %q", ErrInvalidConfig, t.Name)
		}
		columns := make(map[string]bool)
		for _, c := range t.Columns {
			if !validIdentifier(c.Name, 63) || columns[c.Name] || c.Type != "integer" && c.Type != "real" && c.Type != "text" && c.Type != "blob" ||
				c.From != "" && !validIdentifier(c.From, 63) {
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

func (s namespaceSchema) table(name string) (TableSpec, bool) {
	for _, t := range s.Tables {
		if t.Name == name {
			return t, true
		}
	}
	return TableSpec{}, false
}

func (t TableSpec) column(name string) (ColumnSpec, bool) {
	for _, c := range t.Columns {
		if c.Name == name {
			return c, true
		}
	}
	return ColumnSpec{}, false
}

// notNull reports whether the column is declared NOT NULL.
func (t TableSpec) notNull(c ColumnSpec) bool { return c.NotNull || t.inKey(c.Name) }

// renamed reports whether the table or any of its columns names a former
// name, and stored returns the table without those names.
func (t TableSpec) renamed() bool {
	return t.From != "" && t.From != t.Name || slices.ContainsFunc(t.Columns, func(c ColumnSpec) bool { return c.From != "" && c.From != c.Name })
}

func (t TableSpec) stored() TableSpec {
	t.From, t.Columns = "", slices.Clone(t.Columns)
	for i := range t.Columns {
		t.Columns[i].From = ""
	}
	return t
}

func (t TableSpec) inKey(name string) bool {
	for _, c := range t.PrimaryKey {
		if c == name {
			return true
		}
	}
	return false
}

func quoted(name string) string { return `"` + name + `"` }

func (t TableSpec) ddl() string {
	var b strings.Builder
	b.WriteString("CREATE TABLE " + quoted(t.Name) + " (")
	for _, c := range t.Columns {
		b.WriteString(quoted(c.Name) + " " + strings.ToUpper(c.Type))
		if t.notNull(c) {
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

// storeSchema is the SQL schema Zova gives a bound store member.
func storeSchema(s StoreSpec) string {
	if s.Name == zova.DefaultStoreName {
		return s.Role + "_store"
	}
	return s.Role + "_store_" + s.Name
}

// storePath places store files beside the main member, recorded absolute.
func storePath(main string, s StoreSpec) string {
	return strings.TrimSuffix(main, filepath.Ext(main)) + "." + s.Role + "." + s.Name + ".zova"
}

// memberBookkeeping creates a store member's own request results and
// progress, so writers of different members share no rows.
func memberBookkeeping(schema string) string {
	return fmt.Sprintf(`CREATE TABLE %[1]s.jlite_progress (singleton INTEGER PRIMARY KEY CHECK(singleton=1), sequence INTEGER NOT NULL CHECK(sequence>=0));
INSERT INTO %[1]s.jlite_progress VALUES(1,0);
CREATE TABLE %[1]s.jlite_requests (request_id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, sequence INTEGER NOT NULL CHECK(sequence>0));
CREATE INDEX %[1]s.jlite_requests_sequence ON jlite_requests(sequence);`, schema)
}

// decodeCell converts one JSON cell to the column's SQL value.
func decodeCell(c ColumnSpec, raw json.RawMessage) (any, error) {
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

// checkRow validates a relational mutation's cells against its table.
// Insert needs every NOT NULL column, and so does an upsert that inserts;
// update needs at least one column outside the key; delete carries only the
// key.
func (s namespaceSchema) checkRow(m Mutation) (TableSpec, map[string]any, error) {
	t, ok := s.table(m.Table)
	if !ok {
		return t, nil, fmt.Errorf("%w: unknown table %q", ErrInvalidRequest, m.Table)
	}
	cells := make(map[string]any, len(m.Row))
	for name, raw := range m.Row {
		c, ok := t.column(name)
		if !ok {
			return t, nil, fmt.Errorf("%w: unknown column %q", ErrInvalidRequest, name)
		}
		v, err := decodeCell(c, raw)
		if err != nil {
			return t, nil, err
		}
		if v == nil && (c.NotNull || t.inKey(name)) {
			return t, nil, fmt.Errorf("%w: column %q is NOT NULL", ErrInvalidRequest, name)
		}
		if m.Operation == Delete && !t.inKey(name) {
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
		if err := t.complete(cells); err != nil {
			return t, nil, err
		}
	case Update:
		if len(cells) == len(t.PrimaryKey) {
			return t, nil, fmt.Errorf("%w: update sets no column", ErrInvalidRequest)
		}
	}
	return t, cells, nil
}

func (t TableSpec) complete(cells map[string]any) error {
	for _, c := range t.Columns {
		if _, ok := cells[c.Name]; c.NotNull && !ok {
			return fmt.Errorf("%w: missing NOT NULL column %q", ErrInvalidRequest, c.Name)
		}
	}
	return nil
}

func (s namespaceSchema) checkMutations(ms []Mutation) error {
	for _, m := range ms {
		if m.Table == "" {
			continue
		}
		if _, _, err := s.checkRow(m); err != nil {
			return err
		}
	}
	return nil
}

// keyClause returns the WHERE clause and arguments selecting one row.
func (t TableSpec) keyClause(cells map[string]any) (string, []any) {
	parts := make([]string, len(t.PrimaryKey))
	args := make([]any, len(t.PrimaryKey))
	for i, c := range t.PrimaryKey {
		parts[i], args[i] = quoted(c)+"=?", cells[c]
	}
	return strings.Join(parts, " AND "), args
}

// applyRow applies one relational mutation. ErrRowExists and ErrRowNotFound
// reject only the request; every other error is a storage failure.
func (s namespaceSchema) applyRow(db *zova.DB, m Mutation) error {
	t, cells, err := s.checkRow(m)
	if err != nil {
		return err
	}
	where, keyArgs := t.keyClause(cells)
	if m.Operation == Delete {
		return executeSQL(db, "DELETE FROM "+quoted(t.Name)+" WHERE "+where, keyArgs...)
	}
	found, err := exists(db, "SELECT 1 FROM "+quoted(t.Name)+" WHERE "+where, keyArgs...)
	if err != nil {
		return err
	}
	switch {
	case found && m.Operation == Insert:
		return ErrRowExists
	case !found && m.Operation == Update:
		return ErrRowNotFound
	case !found:
		if err := t.complete(cells); err != nil {
			return err
		}
		var names, marks []string
		var args []any
		for _, c := range t.Columns {
			if v, ok := cells[c.Name]; ok {
				names, marks, args = append(names, quoted(c.Name)), append(marks, "?"), append(args, v)
			}
		}
		return executeSQL(db, "INSERT INTO "+quoted(t.Name)+"("+strings.Join(names, ",")+") VALUES("+strings.Join(marks, ",")+")", args...)
	}
	var sets []string
	var args []any
	for _, c := range t.Columns {
		if v, ok := cells[c.Name]; ok && !t.inKey(c.Name) {
			sets, args = append(sets, quoted(c.Name)+"=?"), append(args, v)
		}
	}
	if len(sets) == 0 {
		return nil // an upsert of only the key leaves an existing row as it is
	}
	return executeSQL(db, "UPDATE "+quoted(t.Name)+" SET "+strings.Join(sets, ",")+" WHERE "+where, append(args, keyArgs...)...)
}

// readRow reads one row by primary key and the applied sequence in one
// statement, so both come from the same snapshot.
func readRow(db *zova.DB, t TableSpec, r ReadRequest) (result ReadResult, err error) {
	key, err := decodeKey(t, r.PrimaryKey, "PrimaryKey")
	if err != nil {
		return result, err
	}
	parts := make([]string, len(t.PrimaryKey))
	for i, c := range t.PrimaryKey {
		parts[i] = "r." + quoted(c) + "=?"
	}
	s, err := prepareSQL(db, rowSelect(t)+strings.Join(parts, " AND ")+" WHERE s.singleton=1", key...)
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil {
		return result, err
	}
	if step != zova.StepRow {
		return result, ErrIdentityMismatch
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
func rowSelect(t TableSpec) string {
	cols := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		cols[i] = "r." + quoted(c.Name)
	}
	return "SELECT s.sequence,r." + quoted(t.PrimaryKey[0]) + " IS NOT NULL," + strings.Join(cols, ",") +
		" FROM jlite_state s LEFT JOIN " + quoted(t.Name) + " r ON "
}

// decodeKey decodes a complete primary key of t in key order. field names
// the request field in errors.
func decodeKey(t TableSpec, raw map[string]json.RawMessage, field string) ([]any, error) {
	if len(raw) != len(t.PrimaryKey) {
		return nil, fmt.Errorf("%w: %s holds the complete primary key", ErrInvalidRequest, field)
	}
	key := make([]any, len(t.PrimaryKey))
	for i, name := range t.PrimaryKey {
		cell, ok := raw[name]
		if !ok {
			return nil, fmt.Errorf("%w: %s holds the complete primary key", ErrInvalidRequest, field)
		}
		c, _ := t.column(name)
		v, err := decodeCell(c, cell)
		if err != nil {
			return nil, err
		}
		if v == nil {
			return nil, fmt.Errorf("%w: key column %q is null", ErrInvalidRequest, name)
		}
		key[i] = v
	}
	return key, nil
}

func encodeCell(s *zova.Stmt, i int, c ColumnSpec) (json.RawMessage, error) {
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
