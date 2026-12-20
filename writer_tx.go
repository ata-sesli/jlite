package jlite

import (
	"encoding/base64"
	"errors"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

func txNativeError(err error) error {
	var z *zova.Error
	if errors.As(err, &z) && z.Status == zova.StatusPreparedMemberChanged {
		return errors.Join(errTxInvariant, err)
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
			return "", tokenError(err)
		}
		t.Token = token
	default:
		return "", errTxInvariant
	}
	pos, err := t.Token.Position()
	if err != nil || pos.HistoryID != history {
		return "", errors.Join(ErrObsoleteHistory, err)
	}
	return base64.RawURLEncoding.EncodeToString(t.Token[:]), nil
}

// prepareTx prepares one bounded mutation batch of the namespace and returns
// its token, or reports a deterministic no. The XID is the retry identity,
// separate from the ordinary write request window. The caller holds w.mu.
func (w *Writer) prepareTx(id zova.PreparedXID, batch []Mutation, history string) (token string, rejected bool, err error) {
	outcome, err := w.db.PreparedOutcome(id)
	if err != nil {
		return "", false, txNativeError(err)
	}
	prepared := zova.PreparedToken{State: zova.PreparedTokenUnavailable}
	switch outcome {
	case zova.PreparedOutcomePrepared:
	case zova.PreparedOutcomeUnknown:
		// Rows that do not fit the current schema are a deterministic no.
		if w.schema.checkMutations(batch) != nil {
			return "", true, nil
		}
		if err = w.db.BeginPreparable(zova.PreparableScope{Writes: []zova.PreparedMember{zova.PreparedMain}}); err != nil {
			return "", false, txNativeError(err)
		}
		if err = w.txMutate(batch); err != nil {
			if rollback := w.db.Rollback(); rollback != nil {
				w.failed = errors.Join(err, rollback)
				return "", false, w.failed
			}
			// A row rejection is deterministic: vote no rather than retry.
			if errors.Is(err, ErrSequenceExhausted) || errors.Is(err, ErrRowExists) || errors.Is(err, ErrRowNotFound) {
				return "", true, nil
			}
			return "", false, txNativeError(err)
		}
		prepared, err = w.db.PrepareTransaction(id)
		if err != nil {
			if zova.IsDefinitelyNotPrepared(err) {
				current, lookup := w.db.PreparedOutcome(id)
				if lookup != nil {
					return "", false, txNativeError(lookup)
				}
				if current != zova.PreparedOutcomeUnknown {
					return "", false, errTxInvariant
				}
				return "", true, nil
			}
			return "", false, txNativeError(err)
		}
	default:
		return "", false, errTxInvariant
	}
	// Wake the replication worker so it confirms the prepare.
	w.signal()
	token, err = txToken(w.db, prepared, history)
	return token, false, err
}

func (w *Writer) txMutate(batch []Mutation) error {
	state, err := readWriterState(w.db)
	if err != nil {
		return err
	}
	if state.Sequence >= maxSequence {
		return ErrSequenceExhausted
	}
	for _, m := range batch {
		if err = applyMutation(w.db, w.schema, m); err != nil {
			return err
		}
	}
	return w.advanceSequence(state.Sequence + 1)
}

// resolveTx applies the decision to a prepared transaction and returns the
// resolution's token. An abort of a transaction never prepared here resolves
// without one. The caller holds w.mu.
func (w *Writer) resolveTx(id zova.PreparedXID, decision zova.PreparedDecision, prepared bool, history string) (token string, err error) {
	want := zova.PreparedOutcomeAborted
	if decision == zova.PreparedCommit {
		want = zova.PreparedOutcomeCommitted
	}
	result, err := w.db.ResolvePrepared(id, decision)
	if err != nil {
		return "", txNativeError(err)
	}
	if result.Outcome == zova.PreparedOutcomeUnknown && decision == zova.PreparedAbort && !prepared {
		return "", nil
	}
	if result.Outcome != want {
		return "", errTxInvariant
	}
	if result.Recorded {
		w.signal()
	}
	return txToken(w.db, result.Token, history)
}
