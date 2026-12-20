package jlite

import (
	"errors"
	"fmt"
	"os"
	"slices"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

// liveSchema returns the writer's schema without waiting for a batch.
func (w *Writer) liveSchema() namespaceSchema {
	w.schemaMu.RLock()
	defer w.schemaMu.RUnlock()
	return w.schema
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
	w.trackingRevisions.Add(1)
	w.signal()
	result.Version = target.Version
	if w.managed {
		if result.CommitToken, err = writerToken(w.db); err != nil {
			err = errors.Join(ErrTokenUnavailable, err)
		}
	}
	return result, true, err
}
