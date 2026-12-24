package engine

import (
	"errors"
	"fmt"
	"os"
	"slices"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
)

// LiveSchema returns the writer's schema without waiting for a batch.
func (w *Writer) LiveSchema() NamespaceSchema {
	w.schemaMu.RLock()
	defer w.schemaMu.RUnlock()
	return w.schema
}

// AddStores binds the stores the schema lacks, then commits their request
// ledgers with the next schema version in one transaction on main. A bind
// that the commit did not follow is found bound and kept on the next try.
func (w *Writer) AddStores(stores []jlite.StoreSpec) (result jlite.SchemaResult, changed bool, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err = w.available(); err != nil {
		return result, false, err
	}
	current := w.schema
	result.Version = current.Version
	all := slices.Clone(current.Stores)
	var added []jlite.StoreSpec
	for _, st := range stores {
		if st.Name == "" {
			st = jlite.StoreOf(st.Role, "")
		}
		if !slices.Contains(all, st) {
			all = append(all, st)
			added = append(added, st)
		}
	}
	if len(added) == 0 {
		return result, false, nil
	}
	target := current.next(all, current.Tables)
	if err = target.Validate(); err != nil {
		return result, false, fmt.Errorf("%w: %w", jlite.ErrInvalidRequest, err)
	}
	if w.draining {
		return result, false, jlite.ErrDraining
	}
	// A store change rewrites main's schema: refuse while main or any store is held.
	if len(w.TxHeldMembers()) != 0 {
		return result, false, ErrTxHeld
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
		if err = os.Remove(StorePath(w.path, st, target.Version)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return result, false, err
		}
		if err = createStore(w.db, w.path, st, target.Version); err != nil {
			return result, false, fmt.Errorf("bind %s store %q: %w", st.Role, st.Name, err)
		}
	}
	scope := zova.PreparableScope{Writes: []zova.PreparedMember{zova.PreparedMain}}
	for _, st := range added {
		scope.Writes = append(scope.Writes, zova.PreparedStore(storeRoles[st.Role], st.Name))
	}
	err = w.retryConflicts(func() (bool, error) {
		return w.commitMain(scope, func() (err error) {
			for _, st := range added {
				if err == nil {
					err = w.db.Exec(memberBookkeeping(StoreSchema(st)))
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

// RemoveStores unbinds the stores of stores the schema has, then commits the
// next schema version without them. Each store's writer finishes its
// accepted writes and closes first. Zova leaves the owner's file beside
// main and the next open deletes it. An unbind that the commit did not
// follow leaves the store in the schema but unbound, taking no writes; the
// next try commits.
//
// release, unless nil, makes handles outside the writer give up unbound
// stores. It runs before each unbind, if main's log could be copied: until
// then a handle opened anew claims the file too, after a long wait.
func (w *Writer) RemoveStores(stores []jlite.StoreSpec, release func() error) (result jlite.SchemaResult, changed bool, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err = w.available(); err != nil {
		return result, false, err
	}
	current := w.schema
	result.Version = current.Version
	var kept, removed []jlite.StoreSpec
	for _, st := range current.Stores {
		if slices.ContainsFunc(stores, func(s jlite.StoreSpec) bool { return jlite.StoreOf(s.Role, s.Name) == st }) {
			removed = append(removed, st)
		} else {
			kept = append(kept, st)
		}
	}
	if len(removed) == 0 {
		return result, false, nil
	}
	if w.draining {
		return result, false, jlite.ErrDraining
	}
	// A store change rewrites main's schema: refuse while main or any store is held.
	if len(w.TxHeldMembers()) != 0 {
		return result, false, ErrTxHeld
	}
	bound, err := w.db.ListStores()
	if err != nil {
		return result, false, err
	}
	for _, st := range removed {
		w.storeMu.Lock()
		c := w.stores[st]
		delete(w.stores, st)
		w.storeMu.Unlock()
		if c != nil {
			if err = c.Close(); err != nil {
				return result, false, err
			}
		}
		if err = w.unbindStore(st, bound, release); err != nil {
			return result, false, err
		}
	}
	target := current.next(kept, current.Tables)
	err = w.retryConflicts(func() (bool, error) {
		return w.commitMain(zova.PreparableScope{Writes: []zova.PreparedMember{zova.PreparedMain}}, func() error { return nil }, target)
	})
	if err != nil {
		return result, false, err
	}
	return w.installSchema(target)
}

// unbindStore unbinds st if bound lists it and makes the writer's other
// handles let go of it. Reads that run finish first, and new ones wait until
// it is done, then open the reader pool again. The caller holds w.mu.
func (w *Writer) unbindStore(st jlite.StoreSpec, bound []zova.StoreEntry, release func() error) error {
	w.readMu.Lock()
	defer w.readMu.Unlock()
	if w.readers != nil {
		err := w.readers.Close()
		w.readers = nil
		if err != nil {
			return err
		}
	}
	if i := slices.IndexFunc(bound, func(e zova.StoreEntry) bool { return e.Role == storeRoles[st.Role] && e.Name == st.Name }); i >= 0 {
		copied, err := w.emptyLog(bound[i])
		if err != nil {
			return fmt.Errorf("unbind %s store %q: %w", st.Role, st.Name, err)
		}
		err = w.releaseStores()
		if release != nil && copied {
			err = errors.Join(err, release())
		}
		if err != nil {
			return fmt.Errorf("unbind %s store %q: %w", st.Role, st.Name, err)
		}
		if err := w.db.UnbindNamedStore(storeRoles[st.Role], st.Name); err != nil {
			return fmt.Errorf("unbind %s store %q: %w", st.Role, st.Name, err)
		}
	}
	var err error
	for _, c := range w.writers()[1:] {
		c.mu.Lock()
		if v := c.views[st]; c.db != nil && v != nil {
			c.clearStmts()
			err = errors.Join(err, v.view.Close())
			delete(c.views, st)
		}
		c.mu.Unlock()
	}
	if err = errors.Join(err, w.releaseStores()); err != nil {
		return fmt.Errorf("detach %s store %q: %w", st.Role, st.Name, err)
	}
	return nil
}

// emptyLog copies a store's log into its file and empties it. It fails with
// StatusBusy while another handle reads the store: Zova would then unbind it
// with changes left in the log, and could not open the set again. main
// reports whether main's log was copied too.
func (w *Writer) emptyLog(store zova.StoreEntry) (main bool, err error) {
	members, err := w.db.Checkpoint(zova.CheckpointTruncate)
	if err != nil {
		return false, err
	}
	for _, m := range members {
		if m.Slot == store.Slot && m.Busy {
			return false, &zova.Error{Status: zova.StatusBusy, Name: "ZOVA_BUSY", Message: "a handle still reads the store"}
		}
		main = main || m.Slot == 0 && !m.Busy
	}
	return main, nil
}

// releaseStores makes the store writers' and the spanning writer's handles
// give up unbound stores. A handle detaches one when it next begins a
// transaction, and keeps a claim on its file until a later begin finds
// main's log copied past the removal. An idle handle never begins one, and
// Zova refuses the next unbind on a replicated set while any handle has the
// last one's file. The caller holds w.mu.
func (w *Writer) releaseStores() (err error) {
	for _, c := range w.writers()[1:] {
		c.mu.Lock()
		if c.db != nil {
			if e := c.db.Begin(); e != nil {
				err = errors.Join(err, e)
			} else {
				err = errors.Join(err, c.db.Rollback())
			}
		}
		c.mu.Unlock()
	}
	return err
}

// ChangeSchema moves the namespace to tables. changed reports whether the
// schema changed; tables equal to the current ones change nothing.
func (w *Writer) ChangeSchema(tables []jlite.TableSpec) (result jlite.SchemaResult, changed bool, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err = w.available(); err != nil {
		return result, false, err
	}
	current := w.schema
	result.Version = current.Version
	stored := make([]jlite.TableSpec, len(tables))
	renamed := false
	for i, t := range tables {
		stored[i], renamed = storedTable(t), renamed || hasRenames(t)
	}
	if !renamed && CanonicalSchema(jlite.Schema{Tables: stored}) == CanonicalSchema(jlite.Schema{Tables: current.Tables}) {
		return result, false, nil
	}
	if w.draining {
		return result, false, jlite.ErrDraining
	}
	if w.txHeld {
		return result, false, ErrTxHeld
	}
	plan, err := NamespaceSchema{Schema: jlite.Schema{Stores: current.Stores, Tables: tables}}.transition(current)
	if err != nil {
		return result, false, err
	}
	target := current.next(current.Stores, stored)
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
		w.trackingRevisions.Add(1)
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
func (w *Writer) checkNewTables(target NamespaceSchema) error {
	for _, t := range target.Tables {
		if _, ok := w.schema.Table(t.Name); ok {
			continue
		}
		_, taken, err := IndexSQL(w.db, t.Name)
		if err != nil {
			return err
		}
		if taken {
			return fmt.Errorf("%w: %q names an index", jlite.ErrSchemaConflict, t.Name)
		}
	}
	return nil
}

// commitMain runs change and records target as the schema in one
// transaction declaring scope. clean reports that no transaction remains
// open on the handle.
func (w *Writer) commitMain(scope zova.PreparableScope, change func() error, target NamespaceSchema) (clean bool, err error) {
	if err = w.db.BeginPreparable(scope); err != nil {
		return true, err
	}
	if err = change(); err == nil {
		err = ExecuteSQL(w.db, "UPDATE jlite_state SET schema=? WHERE singleton=1", target.raw)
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
			return w.fail(err)
		}
		if ZovaStatus(err) != zova.StatusConflict || attempt >= conflictRetries {
			return err
		}
	}
}

// installSchema makes the committed target the writer's schema and wakes
// waiters; the change publisher reconciles tracking with it. A managed
// writer's result carries the commit's token.
func (w *Writer) installSchema(target NamespaceSchema) (result jlite.SchemaResult, changed bool, err error) {
	w.schemaMu.Lock()
	w.schema = target
	w.schemaMu.Unlock()
	w.clearStmts()
	w.trackingRevisions.Add(1)
	w.Signal()
	result.Version = target.Version
	if w.managed {
		if result.CommitToken, err = WriterToken(w.db); err != nil {
			err = errors.Join(jlite.ErrTokenUnavailable, err)
		}
	}
	return result, true, err
}
