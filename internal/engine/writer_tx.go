package engine

import (
	"encoding/base64"
	"errors"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
)

// TxNativeError marks a prepared member changing under a transaction as
// ErrTxInvariant.
func TxNativeError(err error) error {
	var z *zova.Error
	if errors.As(err, &z) && z.Status == zova.StatusPreparedMemberChanged {
		return errors.Join(ErrTxInvariant, err)
	}
	return err
}

// Replay after a lost response may use a later covering cut. A missing
// token cannot undo the native result and never counts as receipt.
func txToken(db *zova.DB, t zova.PreparedToken, history string) (string, error) {
	switch t.State {
	case zova.PreparedTokenAvailable:
	case zova.PreparedTokenUnavailable:
		token, err := db.CommitToken()
		if err != nil {
			return "", TokenError(err)
		}
		t.Token = token
	default:
		return "", ErrTxInvariant
	}
	pos, err := t.Token.Position()
	if err != nil || pos.HistoryID != history {
		return "", errors.Join(jlite.ErrObsoleteHistory, err)
	}
	return base64.RawURLEncoding.EncodeToString(t.Token[:]), nil
}

// TxWriter prepares and resolves distributed transactions that change the
// same members of a namespace, as one Zova transaction each.
type TxWriter struct {
	// members are the writers of the members changed, in lock order. target
	// runs the transactions: the only member's writer, or for several the
	// spanning writer.
	members []*Writer
	target  *Writer
}

// TxWriter returns the writer of transactions that change members, in the
// order of WriteRequest.Members; the zero StoreSpec is main. Writers open on
// first use, so the caller holds no writer lock.
func (w *Writer) TxWriter(members []jlite.StoreSpec) (*TxWriter, error) {
	target, spanned, err := w.route(members)
	if err != nil {
		return nil, err
	}
	if spanned == nil {
		spanned = []*Writer{target}
	}
	return &TxWriter{members: spanned, target: target}, nil
}

// Serving runs fn on the handle that runs the transactions, if every member
// is available, while holding the members' locks, which exclude commits to
// them. The methods named Locked are for fn.
func (t *TxWriter) Serving(fn func(db *zova.DB) error) error {
	for _, m := range t.members {
		m.mu.Lock()
		defer m.mu.Unlock()
		if err := m.available(); err != nil {
			return err
		}
	}
	if len(t.members) > 1 {
		t.target.mu.Lock()
		defer t.target.mu.Unlock()
		if err := t.target.available(); err != nil {
			return err
		}
		if err := t.target.spanMembers(t.members); err != nil {
			return err
		}
	}
	return fn(t.target.db)
}

// HoldLocked records that a transaction holds every member, unless one is
// held already, drains or has admitted writes, and reports whether it did.
func (t *TxWriter) HoldLocked() bool {
	for _, m := range t.members {
		m.admitMu.Lock()
		defer m.admitMu.Unlock()
	}
	for _, m := range t.members {
		if m.txHeld || m.draining || m.pendingCount != 0 {
			return false
		}
	}
	for _, m := range t.members {
		m.txHeld = true
	}
	return true
}

// SetHeldLocked records whether a transaction holds the members.
func (t *TxWriter) SetHeldLocked(held bool) {
	for _, m := range t.members {
		m.admitMu.Lock()
		m.txHeld = held
		m.admitMu.Unlock()
	}
}

// SetHeld is SetHeldLocked for a caller outside Serving.
func (t *TxWriter) SetHeld(held bool) {
	for _, m := range t.members {
		m.mu.Lock()
		defer m.mu.Unlock()
	}
	t.SetHeldLocked(held)
}

// TxHeldMembers returns the members, of main and of opened stores, that a
// transaction holds; the zero StoreSpec is main.
func (w *Writer) TxHeldMembers() []jlite.StoreSpec {
	var held []jlite.StoreSpec
	for _, c := range append([]*Writer{w}, w.storeWriters()...) {
		c.admitMu.Lock()
		if c.txHeld {
			var st jlite.StoreSpec
			if c.store != nil {
				st = *c.store
			}
			held = append(held, st)
		}
		c.admitMu.Unlock()
	}
	return held
}

// PrepareLocked prepares one bounded mutation batch of the members and
// returns its token, or reports a deterministic no. It declares only those
// members: Zova holds every member a prepared transaction declares, read or
// written. The XID is the retry identity, separate from the ordinary write
// request window.
func (t *TxWriter) PrepareLocked(id zova.PreparedXID, batch []jlite.Mutation, history string) (token string, rejected bool, err error) {
	w := t.target
	outcome, err := w.db.PreparedOutcome(id)
	if err != nil {
		return "", false, TxNativeError(err)
	}
	prepared := zova.PreparedToken{State: zova.PreparedTokenUnavailable}
	switch outcome {
	case zova.PreparedOutcomePrepared:
	case zova.PreparedOutcomeUnknown:
		// Rows that do not fit the current schema are a deterministic no.
		if w.schema.CheckMutations(batch) != nil {
			return "", true, nil
		}
		if err = w.db.BeginPreparable(w.scope); err != nil {
			return "", false, TxNativeError(err)
		}
		if err = t.mutate(batch); err != nil {
			if rollback := w.db.Rollback(); rollback != nil {
				return "", false, w.fail(errors.Join(err, rollback))
			}
			// A rejected mutation is deterministic: vote no rather than retry.
			if errors.Is(err, jlite.ErrSequenceExhausted) || rejectsRequest(err) {
				return "", true, nil
			}
			return "", false, TxNativeError(err)
		}
		prepared, err = w.db.PrepareTransaction(id)
		if err != nil {
			if zova.IsDefinitelyNotPrepared(err) {
				current, lookup := w.db.PreparedOutcome(id)
				if lookup != nil {
					return "", false, TxNativeError(lookup)
				}
				if current != zova.PreparedOutcomeUnknown {
					return "", false, ErrTxInvariant
				}
				return "", true, nil
			}
			return "", false, TxNativeError(err)
		}
	default:
		return "", false, ErrTxInvariant
	}
	// Wake the replication worker so it confirms the prepare.
	w.Signal()
	token, err = txToken(w.db, prepared, history)
	return token, false, err
}

// mutate applies batch and advances the ledger of every member by one.
func (t *TxWriter) mutate(batch []jlite.Mutation) error {
	for _, m := range t.members {
		sequence, err := t.target.sequence(m.store)
		if err != nil {
			return err
		}
		if sequence >= jlite.MaxSequence {
			return jlite.ErrSequenceExhausted
		}
		if err = t.target.advanceSequence(m.store, sequence+1); err != nil {
			return err
		}
	}
	for _, m := range batch {
		if err := t.target.apply(m); err != nil {
			return err
		}
	}
	return nil
}

// ResolveLocked applies the decision to a prepared transaction and returns
// the resolution's token. An abort of a transaction never prepared here
// resolves without one.
func (t *TxWriter) ResolveLocked(id zova.PreparedXID, decision zova.PreparedDecision, prepared bool, history string) (token string, err error) {
	w := t.target
	want := zova.PreparedOutcomeAborted
	if decision == zova.PreparedCommit {
		want = zova.PreparedOutcomeCommitted
	}
	result, err := w.db.ResolvePrepared(id, decision)
	if err != nil {
		return "", TxNativeError(err)
	}
	if result.Outcome == zova.PreparedOutcomeUnknown && decision == zova.PreparedAbort && !prepared {
		return "", nil
	}
	if result.Outcome != want {
		return "", ErrTxInvariant
	}
	if result.Recorded {
		w.Signal()
	}
	return txToken(w.db, result.Token, history)
}

// ErrTxHeld rejects work on a namespace that a distributed transaction holds.
var ErrTxHeld = errors.New("namespace has outstanding distributed transaction work")

// ErrTxInvariant reports a broken transaction invariant that needs an
// operator.
var ErrTxInvariant = errors.New("transaction invariant violated, intervention required")
