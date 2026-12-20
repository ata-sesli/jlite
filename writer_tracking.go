package jlite

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

// trackingRevision moves on each schema change and on native tracking it
// dropped: the change publisher then reconciles tracking again.
func (w *Writer) trackingRevision() uint64 { return w.trackingRevisions.Load() }

// trackingCall runs a native read under the writer lock.
func (w *Writer) trackingCall(fn func(*zova.DB) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.db == nil || w.closing {
		return ErrWriterClosed
	}
	if w.failed != nil {
		return w.failed
	}
	return fn(w.db)
}

// trackingWrite commits a native tracking change. It waits while the
// writer drains (its final cut must hold) or holds a carried transaction.
func (w *Writer) trackingWrite(fn func(*zova.DB) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.db == nil || w.closing {
		return ErrWriterClosed
	}
	if w.failed != nil {
		return w.failed
	}
	if w.draining || w.txHeld {
		return errTrackingPaused
	}
	if err := fn(w.db); err != nil {
		if zovaStatus(err) == zova.StatusBusy || zovaStatus(err) == zova.StatusConflict {
			return errors.Join(errTrackingPaused, err)
		}
		return err
	}
	w.signal()
	return nil
}

func (w *Writer) trackingStatus(table string) (s zova.TrackingStatus, err error) {
	err = w.trackingCall(func(db *zova.DB) error {
		s, err = db.TrackingStatus(table, false)
		return err
	})
	return s, err
}

// writerToken is the position of the writer's last commit.
func writerToken(db *zova.DB) (string, error) {
	t, err := db.CommitToken()
	if err != nil {
		return "", tokenError(err)
	}
	return base64.RawURLEncoding.EncodeToString(t[:]), nil
}

// reconcileTracking applies the local configuration to the tables of the
// namespace's current schema: track, adjust budgets and untrack. A newly
// tracked table publishes a reset first.
func (w *Writer) reconcileTracking(tracking []TrackingSpec) error {
	want := make(map[string]TrackingSpec, len(tracking))
	for _, t := range tracking {
		want[nativeTable(t.Table)] = t
	}
	candidates := []string{recordsTable}
	for _, t := range w.liveSchema().Tables {
		candidates = append(candidates, t.Name)
	}
	for _, native := range candidates {
		spec, wanted := want[native]
		budgets := zova.TrackingBudgets{Keys: spec.MaxKeys, Bytes: spec.MaxBytes}
		status, err := w.trackingStatus(native)
		switch {
		case zovaStatus(err) == zova.StatusTrackingNotTracked:
			if wanted {
				err = w.trackingWrite(func(db *zova.DB) error { return db.TrackTable(native, budgets) })
			} else {
				err = nil
			}
		case err != nil:
		case !wanted:
			err = w.trackingWrite(func(db *zova.DB) error { return db.UntrackTable(native) })
		case status.Budgets.Keys != budgets.Keys || status.Budgets.Bytes != budgets.Bytes:
			err = w.trackingWrite(func(db *zova.DB) error { return db.SetTrackingBudgets(native, budgets) })
		}
		if err != nil {
			return fmt.Errorf("%s: %w", native, err)
		}
	}
	return nil
}

// registerChanges (re)registers the owner's consumer at the head. The reset
// batch resumes after the registration.
func (w *Writer) registerChanges(native string, incarnation int64) (ChangeBatch, string, error) {
	var b ChangeBatch
	var token string
	err := w.trackingWrite(func(db *zova.DB) error {
		revision, err := db.RegisterTrackingConsumer(native, trackingConsumer, zova.TrackingConsumerOptions{})
		if err != nil {
			return err
		}
		status, err := db.TrackingStatus(native, false)
		if err != nil {
			return err
		}
		b = ChangeBatch{Incarnation: status.Incarnation, Revision: revision, Head: revision}
		token, err = writerToken(db)
		return err
	})
	return b, token, err
}

// readChanges reads one page after cursor in one snapshot and the position
// of that snapshot. Pages are capped below the stream's message size.
func (w *Writer) readChanges(table string, cursor []byte) (ChangeBatch, string, error) {
	native := nativeTable(table)
	for limit := uint32(512); ; limit /= 2 {
		var page zova.TrackingPage
		var token string
		var spec TableSpec
		err := w.trackingCall(func(db *zova.DB) (err error) {
			// The columns in force when the page is read.
			spec, _ = w.schema.table(table)
			if page, err = db.ReadTrackingPage(native, trackingConsumer, cursor, zova.TrackingReadOptions{Limit: limit}); err != nil {
				return err
			}
			token, err = writerToken(db)
			return err
		})
		if err != nil {
			return ChangeBatch{}, "", err
		}
		status, err := w.trackingStatus(native)
		if err != nil {
			return ChangeBatch{}, "", err
		}
		b := ChangeBatch{Incarnation: status.Incarnation, Revision: page.AckRevision, Head: page.Head, Cursor: page.Cursor}
		for _, e := range page.Entries {
			entry, err := changeEntry(table, spec, page.Columns, e)
			if err != nil {
				return ChangeBatch{}, "", err
			}
			b.Entries = append(b.Entries, entry)
		}
		data, err := json.Marshal(b)
		if err != nil {
			return ChangeBatch{}, "", err
		}
		if len(data) <= changesMaxBytes-64<<10 {
			return b, token, nil
		}
		if limit == 1 {
			return ChangeBatch{}, "", fmt.Errorf("%w: one change exceeds the stream message size", ErrInvalidRequest)
		}
	}
}
