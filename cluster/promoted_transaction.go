package cluster

import (
	"context"
	"encoding/hex"
	"errors"
	"reflect"
	"slices"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/engine"
)

// pinPrepared hands every held member's prepared transaction to the
// successor named by the fence.
func (r *Runtime) pinPrepared(ctx context.Context, n *Node, fence *jlite.Placement, hs []txHold) error {
	stream, err := r.controller.txValue("stream")
	if err != nil {
		return err
	}
	// An export of a new history cannot prove individual publication of
	// the resolution that preceded it. Never downgrade that policy.
	if stream == "" || fence.Policy.Write == "published" || len(fence.Candidates) != 1 || fence.Candidates[0].Node != fence.Successor {
		return engine.ErrTxHeld
	}
	fence.Prepared = nil
	for _, h := range hs {
		fence.Prepared = append(fence.Prepared, jlite.PreparedTransfer{Key: h.Key, Stream: stream, Revision: h.Revision, Store: h.Store})
	}
	for i, h := range hs {
		d, j, err := r.transferDecision(ctx, *fence, fence.Prepared[i], h.Database)
		if err != nil {
			return err
		}
		if d.Parts[j].Resolved || d.Complete {
			return engine.ErrTxHeld
		}
		var status zova.PreparedOutcome
		err = n.writer.Locked(func(db *zova.DB) (err error) {
			status, err = db.PreparedOutcome(d.ID)
			return err
		})
		if err != nil {
			return engine.TxNativeError(err)
		}
		if status != zova.PreparedOutcomePrepared {
			return engine.ErrTxInvariant
		}
	}
	return nil
}

// transferOf returns the placement's transfer of transaction key, or nil.
func transferOf(p jlite.Placement, key string) *jlite.PreparedTransfer {
	for i := range p.Prepared {
		if p.Prepared[i].Key == key {
			return &p.Prepared[i]
		}
	}
	return nil
}

func (r *Runtime) transferDecision(ctx context.Context, p jlite.Placement, ref jlite.PreparedTransfer, database string) (txRecord, int, error) {
	site := txSite{r: r, created: ref.Stream}
	d, err := site.read(ctx, ref.Key)
	if err != nil {
		return d, 0, err
	}
	if d.Decision == "" {
		return d, 0, errTxPending
	}
	cut, err := engine.DecodeToken(p.FenceToken)
	if err != nil {
		return d, 0, err
	}
	original := p
	original.FenceToken, original.Successor, original.Prepared = "", "", nil
	original.Revision = ref.Revision
	original.OwnershipEpoch--
	for i, part := range d.Parts {
		if part.Placement.Namespace != p.Namespace {
			continue
		}
		vote, e := engine.DecodeToken(part.PrepareToken)
		if e != nil || part.Database != database || vote.HistoryID != cut.HistoryID || vote.K > cut.K || !reflect.DeepEqual(part.Placement, original) || len(original.Candidates) != 1 || original.Candidates[0].Node != p.Successor {
			return d, 0, engine.ErrTxInvariant
		}
		return d, i, nil
	}
	return d, 0, engine.ErrTxInvariant
}

// Zova cannot enable a new history while a prepared member is held.
// Resolve every transfer on the promoted set before changing jlite_state.
// Main's request sequence advances only if a prepared batch of main
// committed; a store's batch advances the store's own ledger.
func (r *Runtime) resolvePromoted(ctx context.Context, db *zova.DB, p jlite.Placement, w *promotionWork) error {
	state, err := engine.ReadState(db)
	if err != nil {
		return err
	}
	if state.DatabaseID != w.database || state.Namespace != p.Namespace || state.Owner != state.NodeID || state.Owner != p.Owner && state.Owner != p.Successor {
		return jlite.ErrIdentityMismatch
	}
	list, err := db.PreparedTransactions()
	if err != nil {
		return engine.TxNativeError(err)
	}
	for _, x := range list {
		if !x.Installed || transferOf(p, hex.EncodeToString(x.XID[:])) == nil {
			return engine.ErrTxInvariant
		}
	}
	for _, ref := range p.Prepared {
		if err = r.resolveTransfer(ctx, db, p, ref, state.Owner, w); err != nil {
			return err
		}
	}
	return nil
}

func (r *Runtime) resolveTransfer(ctx context.Context, db *zova.DB, p jlite.Placement, ref jlite.PreparedTransfer, owner string, w *promotionWork) error {
	d, _, err := r.transferDecision(ctx, p, ref, w.database)
	if err != nil {
		return err
	}
	decision, want := zova.PreparedAbort, zova.PreparedOutcomeAborted
	if d.Decision == txCommit {
		decision, want = zova.PreparedCommit, zova.PreparedOutcomeCommitted
		if ref.Store == nil {
			w.sequence++
		}
	}
	outcome, err := db.PreparedOutcome(d.ID)
	if err != nil {
		return engine.TxNativeError(err)
	}
	if outcome == want {
		return nil
	}
	if outcome != zova.PreparedOutcomePrepared || owner != p.Owner {
		return engine.ErrTxInvariant
	}
	resolved, err := db.ResolvePrepared(d.ID, decision)
	if err != nil {
		return engine.TxNativeError(err)
	}
	if resolved.Outcome != want {
		return engine.ErrTxInvariant
	}
	return nil
}

// carriedDecision finds the vote a successor carries in its own placement.
// The grant binds it to the predecessor's database, owner and cut.
func (r *Runtime) carriedDecision(ctx context.Context, p jlite.Placement, ref jlite.PreparedTransfer) (txRecord, int, error) {
	g := p.Grant
	site := txSite{r: r, created: ref.Stream}
	d, err := site.read(ctx, ref.Key)
	if err != nil {
		return d, 0, err
	}
	cut, err := engine.DecodeToken(g.Cut)
	if err != nil || d.Decision == "" {
		return d, 0, errors.Join(engine.ErrTxInvariant, err)
	}
	for i, part := range d.Parts {
		if part.Placement.Namespace != p.Namespace {
			continue
		}
		vote, e := engine.DecodeToken(part.PrepareToken)
		if e != nil || part.Database != g.Database || vote.HistoryID != cut.HistoryID || vote.K > cut.K || part.Placement.Revision != ref.Revision || part.Placement.Owner != g.Source {
			return d, 0, engine.ErrTxInvariant
		}
		return d, i, nil
	}
	return d, 0, engine.ErrTxInvariant
}

// The original vote stays bound to its original history. Record a separate
// current-lineage resolution only after the replacement topology catches up.
// Keep both native outcomes and the decision log for later reclamation. Once
// a transaction completes, drop its reference from the placement.
func (r *Runtime) confirmPromoted(ctx context.Context, p jlite.Placement) error {
	n, err := r.node(p.Namespace)
	if err != nil {
		return err
	}
	if n.writer == nil || p.Grant == nil {
		return jlite.ErrNotOwner
	}
	if p.Revision != n.link.revision {
		return jlite.ErrPlacementConflict
	}
	// Sample the cut once, and only if a transaction still needs it.
	var (
		remaining []jlite.PreparedTransfer
		token     string
		ready     bool
	)
	cut := func() (string, bool, error) {
		if token == "" {
			var e error
			if token, ready, e = n.promotedCut(p); e != nil {
				return "", false, e
			}
		}
		return token, ready, nil
	}
	for i, ref := range p.Prepared {
		complete, err := r.confirmTransfer(ctx, n, p, ref, cut)
		if err != nil {
			return err
		}
		if !complete {
			remaining = append(remaining, p.Prepared[i])
		}
	}
	if len(remaining) == len(p.Prepared) {
		return nil
	}
	s, err := r.control(ctx, false)
	if err != nil {
		return err
	}
	next := p
	next.Prepared = remaining
	if next, err = r.storePlacement(ctx, s, next); err != nil {
		return err
	}
	return r.applyPlacement(next)
}

// confirmTransfer records the current-lineage resolution of one carried
// transaction once cut reports the replacement topology caught up, and
// reports whether the transaction completed.
func (r *Runtime) confirmTransfer(ctx context.Context, n *Node, p jlite.Placement, ref jlite.PreparedTransfer, cut func() (string, bool, error)) (bool, error) {
	d, i, err := r.carriedDecision(ctx, p, ref)
	if err != nil {
		return false, err
	}
	part := &d.Parts[i]
	want := zova.PreparedOutcomeAborted
	if d.Decision == txCommit {
		want = zova.PreparedOutcomeCommitted
	}
	var outcome zova.PreparedOutcome
	err = n.writer.Locked(func(db *zova.DB) (err error) {
		outcome, err = db.PreparedOutcome(d.ID)
		return err
	})
	if err != nil {
		return false, engine.TxNativeError(err)
	}
	if outcome != want {
		return false, engine.ErrTxInvariant
	}
	if part.Resolved {
		if part.ResolutionGrant == nil || *part.ResolutionGrant != *p.Grant {
			return false, engine.ErrTxInvariant
		}
		return d.Complete, nil
	}
	token, ready, err := cut()
	if err != nil || !ready {
		return false, err
	}
	grant := *p.Grant
	part.Resolved, part.ResolutionToken, part.ResolutionGrant = true, token, &grant
	site := txSite{r: r, created: ref.Stream}
	_, err = site.append(ctx, d)
	if errors.Is(err, errTxConflict) {
		return false, nil
	}
	return false, err
}

// promotedCut returns the owner's cut and whether every pinned candidate
// and replica received it.
func (n *Node) promotedCut(p jlite.Placement) (string, bool, error) {
	token, err := n.ownerCut()
	if err != nil {
		return "", false, err
	}
	pos, err := engine.DecodeToken(token)
	if err != nil {
		return "", false, err
	}
	status, err := n.Status()
	if err != nil {
		return "", false, err
	}
	if status.DatabaseID != p.Grant.Database || pos.HistoryID != p.Grant.History {
		return "", false, engine.ErrTxInvariant
	}
	if err = confirmCandidates(status, p, pos); errors.Is(err, errTxPending) {
		return token, false, nil
	} else if err != nil {
		return "", false, err
	}
	for _, node := range p.Replicas {
		if !slices.ContainsFunc(status.Standbys, func(a jlite.StandbyProgress) bool { return a.NodeID == node && a.Received >= pos.K }) {
			return token, false, nil
		}
	}
	return token, true, nil
}
