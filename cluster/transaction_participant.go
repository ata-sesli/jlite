package cluster

import (
	"context"
	"errors"
	"slices"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/engine"
)

// Caller holds Runtime.reconcile and verified the authority revision. The
// writer lock excludes regular mutation batches, including canceled callers.
func (t *txSite) local(d txRecord, p *txPart, n *Node, status jlite.NodeStatus) error {
	c, name := t.r.controller, n.writer.Name()
	// The reconcile lock serializes every change of the holds.
	hs, err := c.txHolds(name)
	if err != nil {
		return err
	}
	i := slices.IndexFunc(hs, func(h txHold) bool { return h.Key == d.key() })
	var h txHold
	if i >= 0 {
		h = hs[i]
	}
	// The participant acts on the members the transaction writes: those its
	// hold records, or for a new prepare those its mutations name.
	members, unknown := h.Members, false
	if i < 0 {
		members = jlite.WriteRequest{Mutations: p.Mutations}.Members()
		stores := n.writer.LiveSchema().Stores
		unknown = slices.ContainsFunc(members, func(st jlite.StoreSpec) bool { return st.Role != "" && !slices.Contains(stores, st) })
	}
	known := members
	if unknown {
		known = nil
	}
	w, err := n.writer.TxWriter(known)
	if err != nil {
		return err
	}
	return w.Serving(func(db *zova.DB) error {
		var err error
		// Reclaim as soon as this participant's resolution is recorded.
		done := d.Complete || p.Resolved
		if i < 0 {
			if done {
				return nil
			}
			if d.Decision == txAbort && p.PrepareToken == "" {
				p.Resolved = true
				return nil
			}
			if d.Decision != "" || p.PrepareToken != "" {
				return engine.ErrTxInvariant
			}
			// A store the namespace lacks, a held member and full hold
			// slots are deterministic noes. The hold closes the members'
			// admission at once: no write may queue between this check
			// and the prepare.
			if unknown || !mayHold(hs, members) || !w.HoldLocked() {
				p.Rejected = true
				return nil
			}
			h = txHold{Key: d.key(), Database: status.DatabaseID, History: status.HistoryID, Revision: n.link.revision, Members: members, Parts: map[string][]jlite.StoreSpec{}}
			for _, part := range d.Parts {
				h.Parts[part.Placement.Namespace] = jlite.WriteRequest{Mutations: part.Mutations}.Members()
			}
			hs, i = append(hs, h), len(hs)
			if err = c.setHolds(name, hs); err != nil {
				w.SetHeldLocked(false)
				return err
			}
		}
		if h.Database != status.DatabaseID || h.History != status.HistoryID || h.Revision != n.link.revision ||
			p.Database != "" && (h.Database != p.Database || h.History != p.History) {
			return engine.ErrTxInvariant
		}
		p.Database, p.History = h.Database, h.History
		if done {
			if _, err = db.ForgetPrepared(d.ID); err != nil {
				return engine.TxNativeError(err)
			}
			if err = c.setHolds(name, slices.Delete(hs, i, i+1)); err != nil {
				return err
			}
			w.SetHeldLocked(false)
			n.clearTx(h.Key)
			// Wake a schema change or index build waiting for the hold.
			n.writer.Signal()
			return nil
		}
		if d.Decision == "" {
			n.setTx(h.Key, txState{Parts: h.Parts})
			token, rejected, err := w.PrepareLocked(d.ID, p.Mutations, p.History)
			switch {
			case err != nil:
			case rejected:
				p.Rejected = true
				n.clearTx(h.Key)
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
			return engine.ErrTxInvariant
		}
		n.setTx(h.Key, txState{Parts: h.Parts, Resolving: true})
		token, err := w.ResolveLocked(d.ID, decision, p.PrepareToken != "", p.History)
		if err == nil {
			p.ResolutionToken, p.Resolved = token, true
			n.clearTx(h.Key)
			// Wake a snapshot read waiting for the resolution.
			n.writer.Signal()
		}
		return err
	})
}

// C2 and C5 require every pinned candidate, independent of the namespace's
// ordinary acknowledgement threshold. Re-sample on retry without reapplying.
// The token must also be authoritative, even with no pinned candidate, so a
// counted vote is never past a later revocation's cut.
func replicatedProof(p txPart, s jlite.NodeStatus) error {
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
	pos, err := engine.DecodeToken(token)
	if err != nil {
		return err
	}
	if s.DatabaseID != p.Database || s.HistoryID != p.History {
		return engine.ErrTxInvariant
	}
	if s.Confirmed < pos.K {
		return errTxPending
	}
	return confirmCandidates(s, p.Placement, pos)
}

// awaitConfirmed waits, as a write does, for the authority chain to confirm
// the participant's token, then samples the status again. A failure leaves
// the proof pending.
func awaitConfirmed(ctx context.Context, n *Node, p txPart, timeout time.Duration) (jlite.NodeStatus, error) {
	token := p.PrepareToken
	if p.Resolved {
		token = p.ResolutionToken
	}
	pos, err := engine.DecodeToken(token)
	if err != nil {
		return jlite.NodeStatus{}, errTxPending
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err = n.waitConfirmed(ctx, pos); err != nil {
		return jlite.NodeStatus{}, errors.Join(errTxPending, err)
	}
	return n.Status()
}

func confirmCandidates(s jlite.NodeStatus, a jlite.Placement, pos zova.ReplicationPosition) error {
	if s.AssignmentRevision != a.Revision || s.OwnershipEpoch != a.OwnershipEpoch || s.NodeID != a.Owner || s.HistoryID != pos.HistoryID {
		return engine.ErrTxInvariant
	}
	for _, m := range a.Candidates {
		enrolled, err := engine.DecodeToken(m.AppliedToken)
		if err != nil || enrolled.HistoryID != pos.HistoryID || enrolled.K > pos.K {
			return engine.ErrTxInvariant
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
		ok, err := confirmedAt(s, a.Policy, pos)
		if err != nil {
			return err
		}
		if !ok {
			return errTxPending
		}
	}
	return nil
}
