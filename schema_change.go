package jlite

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

// ErrSchemaConflict rejects a schema change the namespace cannot take: a
// change of stores, an ambiguous rename, an unfinished index build on a
// changed table, or rows that do not fit the new tables.
var ErrSchemaConflict = errors.New("schema change conflicts with the namespace")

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
	s.raw = raw
	return s, nil
}

// tableChange turns one existing table into its successor.
type tableChange struct {
	from, to TableSpec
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
	create []TableSpec
}

// transition plans the change from from to s. A table or column continues
// the one of its name, or the one its From names; every other table and
// column of from is dropped. Stores never change.
func (s namespaceSchema) transition(from namespaceSchema) (plan schemaPlan, err error) {
	if err = s.validate(); err != nil {
		return plan, fmt.Errorf("%w: %w", ErrInvalidRequest, err)
	}
	if !slices.Equal(s.Stores, from.Stores) {
		return plan, fmt.Errorf("%w: stores cannot change", ErrSchemaConflict)
	}
	claimed := make(map[string]bool, len(from.Tables))
	for _, t := range s.Tables {
		source := cmp.Or(t.From, t.Name)
		old, ok := from.table(source)
		switch {
		case !ok && t.From != "":
			return plan, fmt.Errorf("%w: %q renames %q, which does not exist", ErrSchemaConflict, t.Name, t.From)
		case !ok:
			plan.create = append(plan.create, t.stored())
			continue
		case claimed[source]:
			return plan, fmt.Errorf("%w: two tables continue %q", ErrSchemaConflict, source)
		}
		claimed[source] = true
		c, err := t.changeFrom(old)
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
func (t TableSpec) changeFrom(old TableSpec) (tableChange, error) {
	c := tableChange{from: old, to: t.stored(), sources: make([]string, len(t.Columns))}
	used := make(map[string]bool, len(old.Columns))
	for i, col := range t.Columns {
		source := cmp.Or(col.From, col.Name)
		if _, ok := old.column(source); !ok {
			if col.From != "" {
				return c, fmt.Errorf("%w: %q.%q renames %q, which does not exist", ErrSchemaConflict, t.Name, col.Name, col.From)
			}
			continue
		}
		if used[source] {
			return c, fmt.Errorf("%w: two columns of %q continue %q", ErrSchemaConflict, t.Name, source)
		}
		used[source], c.sources[i] = true, source
	}
	c.rebuild = len(t.Columns) < len(old.Columns) || len(t.PrimaryKey) != len(old.PrimaryKey)
	for i, col := range t.Columns {
		if c.rebuild {
			break
		}
		if i >= len(old.Columns) {
			c.rebuild = t.notNull(col)
			continue
		}
		o := old.Columns[i]
		c.rebuild = c.sources[i] != o.Name || col.Type != o.Type || t.notNull(col) != old.notNull(o)
	}
	for i, key := range t.PrimaryKey {
		if c.rebuild {
			break
		}
		at := slices.IndexFunc(t.Columns, func(col ColumnSpec) bool { return col.Name == key })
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
		switch zovaStatus(err) {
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
			return fmt.Errorf("%w: index build %q on %q is unfinished; finish or cancel it first", ErrSchemaConflict, b.Name, b.Table)
		}
	}
	return nil
}

// liveSchema returns the writer's schema without waiting for a batch.
func (w *Writer) liveSchema() namespaceSchema {
	w.schemaMu.RLock()
	defer w.schemaMu.RUnlock()
	return w.schema
}

// ChangeSchema moves a namespace this runtime owns to tables, the complete
// list of its tables after the change. A table or column keeps the data of
// the one with its name, or of the one its From names; tables and columns
// the list leaves out are dropped with their data and indexes. Appending
// nullable columns and renaming change a table in place; other changes,
// such as dropping or retyping a column, changing NOT NULL or the primary
// key, or reordering columns, copy its rows into a new table and keep its
// indexes on surviving columns. A retyped value converts with SQLite's CAST
// and must convert back unchanged. Rows that do not fit, an ambiguous
// rename, an unfinished index build on a reshaped or dropped table, or a
// change of stores fail with ErrSchemaConflict and change nothing.
//
// The change commits on main with the next schema version and reaches
// standbys through replication. It returns, like a write, after
// confirmation and the namespace's acknowledgement policy. A dropped or
// reshaped table that was tracked loses its change history; its
// subscribers receive a reset once it is tracked again. The current tables
// return the current version and change nothing. A pending distributed
// transaction on the namespace delays the change until it resolves or ctx
// ends.
func (r *Runtime) ChangeSchema(ctx context.Context, namespace string, tables []TableSpec) (SchemaResult, error) {
	return r.changeMain(ctx, namespace, func(n *Node, w *Writer) (SchemaResult, bool, error) {
		return w.changeSchema(tables)
	})
}

// AddStores binds stores to a namespace this runtime owns. stores lists
// stores to add; those the namespace already has are left as they are, so
// a retry after a lost reply changes nothing. Each new store gets a file
// beside main, and the namespace's schema moves to the next version.
// Stores are never removed.
//
// A replicated namespace's standbys add the stores when they apply the
// change; they need no new bootstrap. Like ChangeSchema, the call returns
// after confirmation and the namespace's acknowledgement policy, and waits
// out a pending distributed transaction on the namespace.
func (r *Runtime) AddStores(ctx context.Context, namespace string, stores []StoreSpec) (SchemaResult, error) {
	return r.changeMain(ctx, namespace, func(n *Node, w *Writer) (SchemaResult, bool, error) {
		// A bootstrap export copies the set's members: a bind waits for it.
		if n.link != nil {
			n.link.exports.Lock()
			defer n.link.exports.Unlock()
		}
		return w.addStores(stores)
	})
}

// changeMain runs a schema change on main as a write: it waits while a
// distributed transaction holds main, then settles the commit.
func (r *Runtime) changeMain(ctx context.Context, namespace string, change func(*Node, *Writer) (SchemaResult, bool, error)) (SchemaResult, error) {
	n, w, err := r.maintained(namespace)
	if err != nil {
		return SchemaResult{}, err
	}
	if err = r.admitWrite(namespace); err != nil {
		return SchemaResult{}, err
	}
	defer r.finishWrite(namespace)
	// A distributed transaction holds main until it resolves; releasing the
	// hold signals main. Capture the signal before each attempt.
	released := w.changes()
	result, changed, err := change(n, w)
	for errors.Is(err, errTxHeld) {
		select {
		case <-ctx.Done():
			return result, errors.Join(err, ctx.Err())
		case <-w.stop:
			return result, ErrWriterClosed
		case <-released:
		}
		released = w.changes()
		result, changed, err = change(n, w)
	}
	if err != nil || !changed {
		return result, err
	}
	commit := WriteResult{CommitToken: result.CommitToken}
	err = n.settle(ctx, &commit)
	result.Confirmed, result.Acknowledged = commit.Confirmed, commit.Acknowledged
	return result, err
}

// addStores binds the stores the schema lacks, then commits their request
// ledgers with the next schema version in one transaction on main. A bind
// that the commit did not follow is found bound and kept on the next try.
func (w *Writer) addStores(stores []StoreSpec) (result SchemaResult, changed bool, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err = w.available(); err != nil {
		return result, false, err
	}
	current := w.schema
	result.Version = current.Version
	target := namespaceSchema{Stores: slices.Clone(current.Stores), Tables: current.Tables, Version: current.Version + 1}
	var added []StoreSpec
	for _, st := range stores {
		if st.Name == "" {
			st = storeOf(st.Role, "")
		}
		if !slices.Contains(target.Stores, st) {
			target.Stores = append(target.Stores, st)
			added = append(added, st)
		}
	}
	if len(added) == 0 {
		return result, false, nil
	}
	if err = target.validate(); err != nil {
		return result, false, fmt.Errorf("%w: %w", ErrInvalidRequest, err)
	}
	if w.draining {
		return result, false, ErrDraining
	}
	if w.txHeld {
		return result, false, errTxHeld
	}
	bound, err := w.db.ListStores()
	if err != nil {
		return result, false, err
	}
	for _, st := range added {
		if slices.ContainsFunc(bound, func(e zova.StoreEntry) bool { return e.Role == storeRoles[st.Role] && e.Name == st.Name }) {
			continue
		}
		// A file no bind kept holds nothing: create it anew.
		if err = os.Remove(storePath(w.path, st)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return result, false, err
		}
		if err = createStore(w.db, w.path, st); err != nil {
			return result, false, fmt.Errorf("bind %s store %q: %w", st.Role, st.Name, err)
		}
	}
	target.raw = target.canonical()
	scope := zova.PreparableScope{Writes: []zova.PreparedMember{zova.PreparedMain}}
	for _, st := range added {
		scope.Writes = append(scope.Writes, zova.PreparedStore(storeRoles[st.Role], st.Name))
	}
	err = w.retryConflicts(func() (bool, error) {
		return w.commitMain(scope, func() (err error) {
			for _, st := range added {
				if err == nil {
					err = w.db.Exec(memberBookkeeping(storeSchema(st)))
				}
			}
			return err
		}, target)
	})
	if err != nil {
		return result, false, err
	}
	return w.installSchema(target)
}

func (w *Writer) changeSchema(tables []TableSpec) (result SchemaResult, changed bool, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err = w.available(); err != nil {
		return result, false, err
	}
	current := w.schema
	result.Version = current.Version
	stored := make([]TableSpec, len(tables))
	renamed := false
	for i, t := range tables {
		stored[i], renamed = t.stored(), renamed || t.renamed()
	}
	if !renamed && (namespaceSchema{Tables: stored}).canonical() == (namespaceSchema{Tables: current.Tables}).canonical() {
		return result, false, nil
	}
	if w.draining {
		return result, false, ErrDraining
	}
	if w.txHeld {
		return result, false, errTxHeld
	}
	plan, err := namespaceSchema{Stores: current.Stores, Tables: tables}.transition(current)
	if err != nil {
		return result, false, err
	}
	target := namespaceSchema{Stores: current.Stores, Tables: stored, Version: current.Version + 1}
	target.raw = target.canonical()
	if err = plan.checkBuilds(w.db); err != nil {
		return result, false, err
	}
	untrack, err := plan.untracked(w.db)
	if err != nil {
		return result, false, err
	}
	// Tracking calls commit on their own, so a table leaves tracking before
	// the change. Should the change fail, the publisher tracks it again.
	for _, name := range untrack {
		w.trackingRevision.Add(1)
		if err = w.db.UntrackTable(name); err != nil {
			return result, false, fmt.Errorf("untrack %s: %w", name, err)
		}
	}
	err = w.retryConflicts(func() (bool, error) {
		if err := w.checkNewTables(target); err != nil {
			return true, err
		}
		return w.commitMain(w.scope, func() error { return applyPlan(w.db, plan) }, target)
	})
	if err != nil {
		return result, false, err
	}
	return w.installSchema(target)
}

// checkNewTables refuses a table of target that would take an index's name.
func (w *Writer) checkNewTables(target namespaceSchema) error {
	for _, t := range target.Tables {
		if _, ok := w.schema.table(t.Name); ok {
			continue
		}
		_, taken, err := indexSQL(w.db, t.Name)
		if err != nil {
			return err
		}
		if taken {
			return fmt.Errorf("%w: %q names an index", ErrSchemaConflict, t.Name)
		}
	}
	return nil
}

// commitMain runs change and records target as the schema in one
// transaction declaring scope. clean reports that no transaction remains
// open on the handle.
func (w *Writer) commitMain(scope zova.PreparableScope, change func() error, target namespaceSchema) (clean bool, err error) {
	if err = w.db.BeginPreparable(scope); err != nil {
		return true, err
	}
	if err = change(); err == nil {
		err = executeSQL(w.db, "UPDATE jlite_state SET schema=? WHERE singleton=1", target.raw)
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

// retryConflicts runs commit again after a conflict, up to conflictRetries
// times. A failure that leaves a transaction open fails the writer.
func (w *Writer) retryConflicts(commit func() (clean bool, err error)) error {
	for attempt := 0; ; attempt++ {
		clean, err := commit()
		if err == nil {
			return nil
		}
		if !clean {
			w.failed = err
			return err
		}
		if zovaStatus(err) != zova.StatusConflict || attempt >= conflictRetries {
			return err
		}
	}
}

// installSchema makes the committed target the writer's schema and wakes
// waiters; the change publisher reconciles tracking with it. A managed
// writer's result carries the commit's token.
func (w *Writer) installSchema(target namespaceSchema) (result SchemaResult, changed bool, err error) {
	w.schemaMu.Lock()
	w.schema = target
	w.schemaMu.Unlock()
	w.trackingRevision.Add(1)
	w.signal()
	result.Version = target.Version
	if w.managed {
		if result.CommitToken, err = writerToken(w.db); err != nil {
			err = errors.Join(ErrTokenUnavailable, err)
		}
	}
	return result, true, err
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
		if err := db.Exec(t.ddl()); err != nil {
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
		if c.sources[slices.IndexFunc(c.to.Columns, func(col ColumnSpec) bool { return col.Name == key })] != "" {
			continue
		}
		var rows bool
		if rows, err = exists(db, "SELECT 1 FROM "+quoted(c.to.Name)+" LIMIT 1"); err != nil {
			return err
		}
		if rows {
			return fmt.Errorf("%w: new key column %q.%q has no value for existing rows", ErrSchemaConflict, c.to.Name, key)
		}
		break
	}
	var columns, values []string
	for i, col := range c.to.Columns {
		src := c.sources[i]
		if src == "" {
			continue
		}
		old, _ := c.from.column(src)
		value := quoted(src)
		if old.Type != col.Type {
			// A value must survive the conversion and the way back.
			kind := strings.ToUpper(col.Type)
			var lost bool
			lost, err = exists(db, "SELECT 1 FROM "+quoted(c.to.Name)+" WHERE "+value+" IS NOT NULL AND CAST(CAST("+value+" AS "+kind+") AS "+strings.ToUpper(old.Type)+") IS NOT "+value+" LIMIT 1")
			if err != nil {
				return err
			}
			if lost {
				return fmt.Errorf("%w: values of %q.%q do not convert to %s", ErrSchemaConflict, c.to.Name, col.Name, col.Type)
			}
			value = "CAST(" + value + " AS " + kind + ")"
		}
		columns, values = append(columns, quoted(col.Name)), append(values, value)
	}
	next := c.to
	next.Name = "jlite_rebuild"
	if err = db.Exec(next.ddl()); err != nil {
		return err
	}
	// With no column kept, no key column is either, so the table is empty.
	if len(columns) != 0 {
		err = db.Exec("INSERT INTO jlite_rebuild (" + strings.Join(columns, ",") + ") SELECT " + strings.Join(values, ",") + " FROM " + quoted(c.to.Name))
	}
	if zovaStatus(err) == zova.StatusConstraint {
		return fmt.Errorf("%w: rows of %q do not fit its new columns or key: %w", ErrSchemaConflict, c.to.Name, err)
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
	target := namespaceSchema{Tables: []TableSpec{c.to}}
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
		statement, err := x.sql(target)
		if err == nil {
			err = db.Exec(statement)
		}
		if zovaStatus(err) == zova.StatusConstraint {
			return fmt.Errorf("%w: rows of %q break unique index %q: %w", ErrSchemaConflict, c.to.Name, x.Name, err)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// tableIndexes lists a table's declared indexes and their columns.
func tableIndexes(db *zova.DB, table string) (out []IndexSpec, err error) {
	s, err := prepareSQL(db, "SELECT name, sql FROM sqlite_schema WHERE type='index' AND tbl_name=? AND sql IS NOT NULL ORDER BY name", table)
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
		var x IndexSpec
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
	s, err := prepareSQL(db, "SELECT name FROM pragma_index_info(?) ORDER BY seqno", index)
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

// exists reports whether the query returns a row.
func exists(db *zova.DB, query string, args ...any) (found bool, err error) {
	s, err := prepareSQL(db, query, args...)
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	return step == zova.StepRow, err
}

// selectInt returns the first column of the query's first row; found is
// false when it returns no row.
func selectInt(db *zova.DB, query string, args ...any) (value int64, found bool, err error) {
	s, err := prepareSQL(db, query, args...)
	if err != nil {
		return 0, false, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil || step != zova.StepRow {
		return 0, false, err
	}
	value, err = s.ColumnInt64(0)
	return value, err == nil, err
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

// replicaSchema returns the schema the standby's replica holds, from
// its state as read.
func (n *Node) replicaSchema(raw string) (namespaceSchema, error) {
	n.schemaMu.Lock()
	defer n.schemaMu.Unlock()
	if raw != n.schemaRaw {
		s, err := parseSchema(raw)
		if err != nil {
			return s, err
		}
		n.schema, n.schemaRaw = s, raw
	}
	return n.schema, nil
}
