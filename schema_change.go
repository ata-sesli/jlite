package jlite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

// ErrSchemaConflict rejects a schema change that is not additive.
var ErrSchemaConflict = errors.New("schema change is not additive")

// Schema is a namespace's current relational schema and its bound stores.
// Version counts the changes since the namespace was created with the
// tables of its configuration.
type Schema struct {
	Version uint64      `json:"version"`
	Stores  []StoreSpec `json:"stores,omitempty"`
	Tables  []TableSpec `json:"tables,omitempty"`
}

// SchemaResult reports a schema change: the version now in force and, when
// the call changed a replicated namespace's schema, the commit that did,
// with its confirmation and acknowledgement as for a write.
type SchemaResult struct {
	Version      uint64
	CommitToken  string `json:",omitempty"`
	Confirmed    bool   `json:",omitempty"`
	Acknowledged string `json:",omitempty"`
}

func parseSchema(raw string) (s namespaceSchema, err error) {
	if err = json.Unmarshal([]byte(raw), &s); err != nil {
		return s, fmt.Errorf("%w: stored schema: %v", ErrIdentityMismatch, err)
	}
	return s, nil
}

// transition returns the statements that turn from into s. Only additive
// changes pass: new tables, and nullable columns appended to a table.
// Stores, keys and existing columns never change.
func (s namespaceSchema) transition(from namespaceSchema) ([]string, error) {
	if err := s.validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidRequest, err)
	}
	if !slices.Equal(s.Stores, from.Stores) {
		return nil, fmt.Errorf("%w: stores cannot change", ErrSchemaConflict)
	}
	var ddl []string
	for _, old := range from.Tables {
		t, ok := s.table(old.Name)
		if !ok {
			return nil, fmt.Errorf("%w: table %q cannot be dropped", ErrSchemaConflict, old.Name)
		}
		if !slices.Equal(t.PrimaryKey, old.PrimaryKey) {
			return nil, fmt.Errorf("%w: the primary key of %q cannot change", ErrSchemaConflict, old.Name)
		}
		if len(t.Columns) < len(old.Columns) || !slices.Equal(t.Columns[:len(old.Columns)], old.Columns) {
			return nil, fmt.Errorf("%w: columns of %q can only be appended", ErrSchemaConflict, old.Name)
		}
		for _, c := range t.Columns[len(old.Columns):] {
			if c.NotNull {
				return nil, fmt.Errorf("%w: added column %q.%q must be nullable", ErrSchemaConflict, t.Name, c.Name)
			}
			ddl = append(ddl, "ALTER TABLE "+quoted(t.Name)+" ADD COLUMN "+quoted(c.Name)+" "+strings.ToUpper(c.Type))
		}
	}
	for _, t := range s.Tables {
		if _, ok := from.table(t.Name); !ok {
			ddl = append(ddl, t.ddl())
		}
	}
	return ddl, nil
}

// liveSchema returns the writer's schema without waiting for a batch.
func (w *Writer) liveSchema() namespaceSchema {
	w.schemaMu.RLock()
	defer w.schemaMu.RUnlock()
	return w.schema
}

// ChangeSchema moves a namespace this runtime owns to tables, the complete
// list of its tables after the change. Only additive changes pass: new
// tables, and nullable columns appended to existing tables; anything else
// fails with ErrSchemaConflict. The change commits on main with the next
// schema version and reaches standbys through replication. It returns, like
// a write, after confirmation and the namespace's acknowledgement policy.
// The current tables return the current version and change nothing. A
// pending distributed transaction on the namespace delays the change until
// it resolves or ctx ends.
func (r *Runtime) ChangeSchema(ctx context.Context, namespace string, tables []TableSpec) (SchemaResult, error) {
	n, w, err := r.maintained(namespace)
	if err != nil {
		return SchemaResult{}, err
	}
	if err = r.admitWrite(namespace); err != nil {
		return SchemaResult{}, err
	}
	defer r.finishWrite(namespace)
	// A distributed transaction holds main until it resolves.
	result, changed, err := w.changeSchema(tables)
	for errors.Is(err, errTxHeld) {
		select {
		case <-ctx.Done():
			return result, errors.Join(err, ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
		result, changed, err = w.changeSchema(tables)
	}
	if err != nil || !changed {
		return result, err
	}
	commit := WriteResult{CommitToken: result.CommitToken}
	err = n.settle(ctx, &commit)
	result.Confirmed, result.Acknowledged = commit.Confirmed, commit.Acknowledged
	return result, err
}

func (w *Writer) changeSchema(tables []TableSpec) (result SchemaResult, changed bool, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err = w.available(); err != nil {
		return result, false, err
	}
	current := w.schema
	result.Version = current.Version
	if (namespaceSchema{Tables: tables}).canonical() == (namespaceSchema{Tables: current.Tables}).canonical() {
		return result, false, nil
	}
	if w.draining {
		return result, false, ErrDraining
	}
	if w.txHeld {
		return result, false, errTxHeld
	}
	target := namespaceSchema{Stores: current.Stores, Tables: tables, Version: current.Version + 1}
	ddl, err := target.transition(current)
	if err != nil {
		return result, false, err
	}
	for attempt := 0; ; attempt++ {
		var clean bool
		if clean, err = w.applySchema(target, ddl); err == nil {
			break
		}
		if !clean {
			w.failed = err
			return result, false, err
		}
		if zovaStatus(err) != zova.StatusConflict || attempt >= conflictRetries {
			return result, false, err
		}
	}
	w.schemaMu.Lock()
	w.schema = target
	w.schemaMu.Unlock()
	w.signal()
	result.Version = target.Version
	if w.managed {
		if result.CommitToken, err = writerToken(w.db); err != nil {
			err = errors.Join(ErrTokenUnavailable, err)
		}
	}
	return result, true, err
}

// applySchema commits the statements and the new version in one transaction
// on main. clean reports that no transaction remains open on the handle.
func (w *Writer) applySchema(target namespaceSchema, ddl []string) (clean bool, err error) {
	for _, t := range target.Tables {
		if _, ok := w.schema.table(t.Name); ok {
			continue
		}
		// A table cannot take the name of an index.
		var taken bool
		if _, taken, err = indexSQL(w.db, t.Name); err != nil {
			return true, err
		}
		if taken {
			return true, fmt.Errorf("%w: %q names an index", ErrSchemaConflict, t.Name)
		}
	}
	if err = w.db.BeginPreparable(w.scope); err != nil {
		return true, err
	}
	for _, statement := range ddl {
		if err = w.db.Exec(statement); err != nil {
			break
		}
	}
	if err == nil {
		err = executeSQL(w.db, "UPDATE jlite_state SET schema=? WHERE singleton=1", target.canonical())
	}
	if err == nil {
		err = w.db.Commit()
	}
	if err == nil {
		return true, nil
	}
	rollback := w.db.Rollback()
	return rollback == nil, errors.Join(err, rollback)
}

// Schema returns a namespace's current schema, on the owner or a standby.
func (r *Runtime) Schema(namespace string) (Schema, error) {
	n, err := r.node(namespace)
	if err != nil {
		return Schema{}, err
	}
	var out Schema
	err = n.withDB(func(_ *zova.DB, s namespaceSchema) error {
		out = Schema{Version: s.Version, Stores: slices.Clone(s.Stores), Tables: slices.Clone(s.Tables)}
		return nil
	})
	return out, err
}

// replicaSchemaLocked returns the schema the standby's replica holds, from
// its state as read. The caller holds n.mu.
func (n *Node) replicaSchemaLocked(raw string) (namespaceSchema, error) {
	if raw != n.schemaRaw {
		s, err := parseSchema(raw)
		if err != nil {
			return s, err
		}
		n.schema, n.schemaRaw = s, raw
	}
	return n.schema, nil
}
