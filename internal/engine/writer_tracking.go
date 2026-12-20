package engine

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
)

// TrackingRevision moves on each schema change and on native tracking it
// dropped: the change publisher then reconciles tracking again.
func (w *Writer) TrackingRevision() uint64 { return w.trackingRevisions.Load() }

// trackingCall runs a native read under the writer lock.
func (w *Writer) trackingCall(fn func(*zova.DB) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.db == nil || w.closing {
		return jlite.ErrWriterClosed
	}
	if w.failed != nil {
		return w.failed
	}
	return fn(w.db)
}

// TrackingWrite commits a native tracking change. It waits while the
// writer drains (its final cut must hold) or holds a carried transaction.
func (w *Writer) TrackingWrite(fn func(*zova.DB) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.db == nil || w.closing {
		return jlite.ErrWriterClosed
	}
	if w.failed != nil {
		return w.failed
	}
	if w.draining || w.txHeld {
		return ErrTrackingPaused
	}
	if err := fn(w.db); err != nil {
		if ZovaStatus(err) == zova.StatusBusy || ZovaStatus(err) == zova.StatusConflict {
			return errors.Join(ErrTrackingPaused, err)
		}
		return err
	}
	w.Signal()
	return nil
}

// TrackingStatus reports Zova's change tracking of table.
func (w *Writer) TrackingStatus(table string) (s zova.TrackingStatus, err error) {
	err = w.trackingCall(func(db *zova.DB) error {
		s, err = db.TrackingStatus(table, false)
		return err
	})
	return s, err
}

// WriterToken is the position of the writer's last commit.
func WriterToken(db *zova.DB) (string, error) {
	t, err := db.CommitToken()
	if err != nil {
		return "", TokenError(err)
	}
	return base64.RawURLEncoding.EncodeToString(t[:]), nil
}

// ReconcileTracking applies the local configuration to the tables of the
// namespace's current schema: track, adjust budgets and untrack. A newly
// tracked table publishes a reset first.
func (w *Writer) ReconcileTracking(tracking []jlite.TrackingSpec) error {
	want := make(map[string]jlite.TrackingSpec, len(tracking))
	for _, t := range tracking {
		want[NativeTable(t.Table)] = t
	}
	candidates := []string{recordsTable}
	for _, t := range w.LiveSchema().Tables {
		candidates = append(candidates, t.Name)
	}
	for _, native := range candidates {
		spec, wanted := want[native]
		budgets := zova.TrackingBudgets{Keys: spec.MaxKeys, Bytes: spec.MaxBytes}
		status, err := w.TrackingStatus(native)
		switch {
		case ZovaStatus(err) == zova.StatusTrackingNotTracked:
			if wanted {
				err = w.TrackingWrite(func(db *zova.DB) error { return db.TrackTable(native, budgets) })
			} else {
				err = nil
			}
		case err != nil:
		case !wanted:
			err = w.TrackingWrite(func(db *zova.DB) error { return db.UntrackTable(native) })
		case status.Budgets.Keys != budgets.Keys || status.Budgets.Bytes != budgets.Bytes:
			err = w.TrackingWrite(func(db *zova.DB) error { return db.SetTrackingBudgets(native, budgets) })
		}
		if err != nil {
			return fmt.Errorf("%s: %w", native, err)
		}
	}
	return nil
}

// RegisterChanges (re)registers the owner's consumer at the head. The reset
// batch resumes after the registration.
func (w *Writer) RegisterChanges(native string, incarnation int64) (jlite.ChangeBatch, string, error) {
	var b jlite.ChangeBatch
	var token string
	err := w.TrackingWrite(func(db *zova.DB) error {
		revision, err := db.RegisterTrackingConsumer(native, TrackingConsumer, zova.TrackingConsumerOptions{})
		if err != nil {
			return err
		}
		status, err := db.TrackingStatus(native, false)
		if err != nil {
			return err
		}
		b = jlite.ChangeBatch{Incarnation: status.Incarnation, Revision: revision, Head: revision}
		token, err = WriterToken(db)
		return err
	})
	return b, token, err
}

// ReadChanges reads one page after cursor in one snapshot and the position
// of that snapshot. Pages are capped below the stream's message size.
func (w *Writer) ReadChanges(table string, cursor []byte) (jlite.ChangeBatch, string, error) {
	native := NativeTable(table)
	for limit := uint32(512); ; limit /= 2 {
		var page zova.TrackingPage
		var token string
		var spec jlite.TableSpec
		err := w.trackingCall(func(db *zova.DB) (err error) {
			// The columns in force when the page is read.
			spec, _ = w.schema.Table(table)
			if page, err = db.ReadTrackingPage(native, TrackingConsumer, cursor, zova.TrackingReadOptions{Limit: limit}); err != nil {
				return err
			}
			token, err = WriterToken(db)
			return err
		})
		if err != nil {
			return jlite.ChangeBatch{}, "", err
		}
		status, err := w.TrackingStatus(native)
		if err != nil {
			return jlite.ChangeBatch{}, "", err
		}
		b := jlite.ChangeBatch{Incarnation: status.Incarnation, Revision: page.AckRevision, Head: page.Head, Cursor: page.Cursor}
		for _, e := range page.Entries {
			entry, err := changeEntry(table, spec, page.Columns, e)
			if err != nil {
				return jlite.ChangeBatch{}, "", err
			}
			b.Entries = append(b.Entries, entry)
		}
		data, err := json.Marshal(b)
		if err != nil {
			return jlite.ChangeBatch{}, "", err
		}
		if len(data) <= ChangesMaxBytes-64<<10 {
			return b, token, nil
		}
		if limit == 1 {
			return jlite.ChangeBatch{}, "", fmt.Errorf("%w: one change exceeds the stream message size", jlite.ErrInvalidRequest)
		}
	}
}
