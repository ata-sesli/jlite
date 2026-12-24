package cluster

import (
	"context"
	"errors"
	"slices"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/engine"
)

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
func (r *Runtime) ChangeSchema(ctx context.Context, namespace string, tables []jlite.TableSpec) (jlite.SchemaResult, error) {
	return r.changeMain(ctx, namespace, func(n *Node, w *engine.Writer) (jlite.SchemaResult, bool, error) {
		return w.ChangeSchema(tables)
	})
}

// AddStores binds stores to a namespace this runtime owns. stores lists
// stores to add; those the namespace already has are left as they are, so
// a retry after a lost reply changes nothing. Each new store gets a file
// beside main, and the namespace's schema moves to the next version. A
// store removed earlier comes back empty.
//
// A replicated namespace's standbys add the stores when they apply the
// change; they need no new bootstrap. Like ChangeSchema, the call returns
// after confirmation and the namespace's acknowledgement policy, and waits
// out a pending distributed transaction on the namespace.
func (r *Runtime) AddStores(ctx context.Context, namespace string, stores []jlite.StoreSpec) (jlite.SchemaResult, error) {
	return r.changeMain(ctx, namespace, func(n *Node, w *engine.Writer) (jlite.SchemaResult, bool, error) {
		// A bootstrap export copies the set's members: a bind waits for it.
		if n.link != nil {
			n.link.exports.Lock()
			defer n.link.exports.Unlock()
		}
		return w.AddStores(stores)
	})
}

// RemoveStores unbinds stores from a namespace this runtime owns and moves
// its schema to the next version without them. Stores the namespace lacks
// are skipped, so a retry after a lost reply changes nothing. A removed
// store's data is gone: writes and reads naming it fail with
// ErrInvalidRequest, and the store's request ledger goes with it. Its
// accepted writes finish first. The owner deletes the store's file the
// next time it opens the namespace, once no handle holds it.
//
// A replicated namespace's history ends the store's stream at the owner's
// next cut; standbys delete their copies as they apply it, and once they
// have applied the removal fail reads naming the store at once. Adding the same
// store back fails until that cut. Like AddStores, the call returns after
// confirmation and the namespace's acknowledgement policy, and waits out a
// pending distributed transaction on the namespace. It fails with Zova's Busy
// while a handle still reads the store; retry it. A call that fails after
// unbinding leaves the store taking no writes; retry it.
func (r *Runtime) RemoveStores(ctx context.Context, namespace string, stores []jlite.StoreSpec) (jlite.SchemaResult, error) {
	return r.changeMain(ctx, namespace, func(n *Node, w *engine.Writer) (jlite.SchemaResult, bool, error) {
		// Zova refuses an unbind while a bootstrap export copies the set.
		if n.link != nil {
			n.link.exports.Lock()
			defer n.link.exports.Unlock()
			return w.RemoveStores(stores, n.link.restartProducer)
		}
		return w.RemoveStores(stores, nil)
	})
}

// changeMain runs a schema change on main as a write: it waits while a
// distributed transaction holds main, then settles the commit.
func (r *Runtime) changeMain(ctx context.Context, namespace string, change func(*Node, *engine.Writer) (jlite.SchemaResult, bool, error)) (jlite.SchemaResult, error) {
	n, w, err := r.maintained(namespace)
	if err != nil {
		return jlite.SchemaResult{}, err
	}
	if err = r.admitWrite(namespace); err != nil {
		return jlite.SchemaResult{}, err
	}
	defer r.finishWrite(namespace)
	// A distributed transaction holds main until it resolves; releasing the
	// hold signals main. Capture the signal before each attempt.
	released := w.Changes()
	result, changed, err := change(n, w)
	for errors.Is(err, engine.ErrTxHeld) {
		select {
		case <-ctx.Done():
			return result, errors.Join(err, ctx.Err())
		case <-w.Stopped():
			return result, jlite.ErrWriterClosed
		case <-released:
		}
		released = w.Changes()
		result, changed, err = change(n, w)
	}
	if err != nil || !changed {
		return result, err
	}
	commit := jlite.WriteResult{CommitToken: result.CommitToken}
	err = n.settle(ctx, &commit)
	result.Confirmed, result.Acknowledged = commit.Confirmed, commit.Acknowledged
	return result, err
}

// Schema returns a namespace's current schema, on the owner or a standby.
func (r *Runtime) Schema(namespace string) (jlite.Schema, error) {
	n, err := r.node(namespace)
	if err != nil {
		return jlite.Schema{}, err
	}
	var out jlite.Schema
	err = n.withDB(func(_ *zova.DB, s engine.NamespaceSchema) error {
		out = jlite.Schema{Version: s.Version, Stores: slices.Clone(s.Stores), Tables: slices.Clone(s.Tables)}
		return nil
	})
	return out, err
}

// replicaSchema returns the schema the standby's replica holds, from
// its state as read.
func (n *Node) replicaSchema(raw string) (engine.NamespaceSchema, error) {
	n.schemaMu.Lock()
	defer n.schemaMu.Unlock()
	if raw != n.schemaRaw {
		s, err := engine.ParseSchema(raw)
		if err != nil {
			return s, err
		}
		n.schema, n.schemaRaw = s, raw
	}
	return n.schema, nil
}
