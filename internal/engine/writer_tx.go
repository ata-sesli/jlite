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

// PrepareTx prepares one bounded mutation batch of the writer's member, main
// or one store, and returns its token, or reports a deterministic no. It
// declares only that member: Zova holds every member a prepared transaction
// declares, read or written. The XID is the retry identity, separate from
// the ordinary write request window. The caller holds w.mu.
func (w *Writer) PrepareTx(id zova.PreparedXID, batch []jlite.Mutation, history string) (token string, rejected bool, err error) {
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
		if err = w.txMutate(batch); err != nil {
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

func (w *Writer) txMutate(batch []jlite.Mutation) error {
	sequence, err := w.sequence()
	if err != nil {
		return err
	}
	if sequence >= jlite.MaxSequence {
		return jlite.ErrSequenceExhausted
	}
	for _, m := range batch {
		if w.store != nil {
			err = w.applyStore(m)
		} else {
			err = w.applyMutation(m)
		}
		if err != nil {
			return err
		}
	}
	return w.advanceSequence(sequence + 1)
}

// ResolveTx applies the decision to a prepared transaction and returns the
// resolution's token. An abort of a transaction never prepared here resolves
// without one. The caller holds w.mu.
func (w *Writer) ResolveTx(id zova.PreparedXID, decision zova.PreparedDecision, prepared bool, history string) (token string, err error) {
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
