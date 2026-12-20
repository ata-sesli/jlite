package jlite

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"time"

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

// One bounded mutation batch per namespace. The XID is the retry identity,
// separate from the ordinary write request window.
func (w *Writer) prepareTx(id zova.PreparedXID, p *txPart) error {
	outcome, err := w.db.PreparedOutcome(id)
	if err != nil {
		return txNativeError(err)
	}
	token := zova.PreparedToken{State: zova.PreparedTokenUnavailable}
	switch outcome {
	case zova.PreparedOutcomePrepared:
	case zova.PreparedOutcomeUnknown:
		// Rows that do not fit the current schema are a deterministic no.
		if w.schema.checkMutations(p.Mutations) != nil {
			p.Rejected = true
			return nil
		}
		if err = w.db.BeginPreparable(zova.PreparableScope{Writes: []zova.PreparedMember{zova.PreparedMain}}); err != nil {
			return txNativeError(err)
		}
		if err = w.txMutate(p.Mutations); err != nil {
			if rollback := w.db.Rollback(); rollback != nil {
				w.failed = errors.Join(err, rollback)
				return w.failed
			}
			// A row rejection is deterministic: vote no rather than retry.
			if errors.Is(err, ErrSequenceExhausted) || errors.Is(err, ErrRowExists) || errors.Is(err, ErrRowNotFound) {
				p.Rejected = true
				return nil
			}
			return txNativeError(err)
		}
		token, err = w.db.PrepareTransaction(id)
		if err != nil {
			if zova.IsDefinitelyNotPrepared(err) {
				current, lookup := w.db.PreparedOutcome(id)
				if lookup != nil {
					return txNativeError(lookup)
				}
				if current != zova.PreparedOutcomeUnknown {
					return errTxInvariant
				}
				p.Rejected = true
				return nil
			}
			return txNativeError(err)
		}
	default:
		return errTxInvariant
	}
	// Wake the replication worker so it confirms the prepare.
	w.signal()
	p.PrepareToken, err = txToken(w.db, token, p.History)
	return err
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

func (w *Writer) resolveTx(d txRecord, p *txPart) error {
	decision, want := zova.PreparedAbort, zova.PreparedOutcomeAborted
	switch d.Decision {
	case txCommit:
		decision, want = zova.PreparedCommit, zova.PreparedOutcomeCommitted
	case txAbort:
	default:
		return errTxInvariant
	}
	result, err := w.db.ResolvePrepared(d.ID, decision)
	if err != nil {
		return txNativeError(err)
	}
	if result.Outcome == zova.PreparedOutcomeUnknown && d.Decision == txAbort && p.PrepareToken == "" {
		p.Resolved = true
		return nil
	}
	if result.Outcome != want {
		return errTxInvariant
	}
	if result.Recorded {
		w.signal()
	}
	p.ResolutionToken, err = txToken(w.db, result.Token, p.History)
	p.Resolved = err == nil
	return err
}

// Caller holds Runtime.reconcile and verified the authority revision. The
// writer lock excludes regular mutation batches, including canceled callers.
func (t *txSite) local(d txRecord, p *txPart, n *Node, status NodeStatus) error {
	c, w := t.r.controller, n.writer
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.available(); err != nil {
		return err
	}
	h, err := c.hold(w.namespace)
	if err != nil {
		return err
	}
	// Reclaim as soon as this participant's resolution is recorded.
	done := d.Complete || p.Resolved
	if h.Key != d.key() {
		if done {
			return nil
		}
		if d.Decision == txAbort && p.PrepareToken == "" {
			p.Resolved = true
			return nil
		}
		if d.Decision != "" || p.PrepareToken != "" {
			return errTxInvariant
		}
		if h.Key != "" || w.draining || w.pendingCount != 0 {
			p.Rejected = true
			return nil
		}
		h = txHold{Key: d.key(), Database: status.DatabaseID, History: status.HistoryID, Revision: n.link.revision}
		data, err := json.Marshal(h)
		if err != nil {
			return err
		}
		if err = executeSQL(c.db, "INSERT INTO transaction_work VALUES(?,?)", "hold."+w.namespace, string(data)); err != nil {
			return err
		}
		w.txHeld = true
	}
	if h.Database != status.DatabaseID || h.History != status.HistoryID || h.Revision != n.link.revision ||
		p.Database != "" && (h.Database != p.Database || h.History != p.History) {
		return errTxInvariant
	}
	p.Database, p.History = h.Database, h.History
	if done {
		if _, err = w.db.ForgetPrepared(d.ID); err != nil {
			return txNativeError(err)
		}
		if err = executeSQL(c.db, "DELETE FROM transaction_work WHERE name=?", "hold."+w.namespace); err != nil {
			return err
		}
		w.txHeld = false
		// Wake a schema change or index build waiting for the hold.
		w.signal()
		return nil
	}
	if d.Decision == "" {
		return w.prepareTx(d.ID, p)
	}
	return w.resolveTx(d, p)
}

// C2 and C5 require every pinned candidate, independent of the namespace's
// ordinary acknowledgement threshold. Re-sample on retry without reapplying.
// The token must also be authoritative, even with no pinned candidate, so a
// counted vote is never past a later revocation's cut.
func replicatedProof(p txPart, s NodeStatus) error {
	token := p.PrepareToken
	if p.Resolved {
		token = p.ResolutionToken
	}
	if token == "" {
		if p.Rejected || p.Resolved && p.PrepareToken == "" {
			return nil
		}
		return errTxPending
	}
	pos, err := decodeToken(token)
	if err != nil {
		return err
	}
	if s.DatabaseID != p.Database || s.HistoryID != p.History {
		return errTxInvariant
	}
	if s.Confirmed < pos.K {
		return errTxPending
	}
	return s.confirmCandidates(p.Placement, pos)
}

// awaitConfirmed waits, as a write does, for the authority chain to confirm
// the participant's token, then samples the status again. A failure leaves
// the proof pending.
func awaitConfirmed(ctx context.Context, n *Node, p txPart, timeout time.Duration) (NodeStatus, error) {
	token := p.PrepareToken
	if p.Resolved {
		token = p.ResolutionToken
	}
	pos, err := decodeToken(token)
	if err != nil {
		return NodeStatus{}, errTxPending
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err = n.waitConfirmed(ctx, pos); err != nil {
		return NodeStatus{}, errors.Join(errTxPending, err)
	}
	return n.Status()
}

func (s NodeStatus) confirmCandidates(a Placement, pos zova.ReplicationPosition) error {
	if s.AssignmentRevision != a.Revision || s.OwnershipEpoch != a.OwnershipEpoch || s.NodeID != a.Owner || s.HistoryID != pos.HistoryID {
		return errTxInvariant
	}
	for _, m := range a.Candidates {
		enrolled, err := decodeToken(m.AppliedToken)
		if err != nil || enrolled.HistoryID != pos.HistoryID || enrolled.K > pos.K {
			return errTxInvariant
		}
		covered := false
		for _, ack := range s.Standbys {
			if ack.NodeID == m.Node && ack.Identity == m.Identity && ack.Received >= pos.K {
				covered = true
				break
			}
		}
		if !covered {
			return errTxPending
		}
	}
	if a.Policy.Write != "local" {
		ok, err := s.confirmed(a.Policy, pos)
		if err != nil {
			return err
		}
		if !ok {
			return errTxPending
		}
	}
	return nil
}
