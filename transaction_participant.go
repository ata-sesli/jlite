package jlite

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

// Caller holds Runtime.reconcile and verified the authority revision. The
// writer lock excludes regular mutation batches, including canceled callers.
func (t *txSite) local(d txRecord, p *txPart, n *Node, status NodeStatus) error {
	c, w := t.r.controller, n.writer
	return w.serving(func(db *zova.DB, _ namespaceSchema) error {
		h, err := c.hold(w.name())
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
			if h.Key != "" || w.busyLocked() {
				p.Rejected = true
				return nil
			}
			h = txHold{Key: d.key(), Database: status.DatabaseID, History: status.HistoryID, Revision: n.link.revision}
			data, err := json.Marshal(h)
			if err != nil {
				return err
			}
			if err = executeSQL(c.db, "INSERT INTO transaction_work VALUES(?,?)", "hold."+w.name(), string(data)); err != nil {
				return err
			}
			w.setTxHeldLocked(true)
		}
		if h.Database != status.DatabaseID || h.History != status.HistoryID || h.Revision != n.link.revision ||
			p.Database != "" && (h.Database != p.Database || h.History != p.History) {
			return errTxInvariant
		}
		p.Database, p.History = h.Database, h.History
		if done {
			if _, err = db.ForgetPrepared(d.ID); err != nil {
				return txNativeError(err)
			}
			if err = executeSQL(c.db, "DELETE FROM transaction_work WHERE name=?", "hold."+w.name()); err != nil {
				return err
			}
			w.setTxHeldLocked(false)
			// Wake a schema change or index build waiting for the hold.
			w.signal()
			return nil
		}
		if d.Decision == "" {
			token, rejected, err := w.prepareTx(d.ID, p.Mutations, p.History)
			switch {
			case err != nil:
			case rejected:
				p.Rejected = true
			default:
				p.PrepareToken = token
			}
			return err
		}
		decision := zova.PreparedAbort
		switch d.Decision {
		case txCommit:
			decision = zova.PreparedCommit
		case txAbort:
		default:
			return errTxInvariant
		}
		token, err := w.resolveTx(d.ID, decision, p.PrepareToken != "", p.History)
		if err == nil {
			p.ResolutionToken, p.Resolved = token, true
		}
		return err
	})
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
