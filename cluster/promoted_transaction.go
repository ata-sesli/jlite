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

// pinPrepared hands every prepared transaction to the successor named by the
// fence.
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
		fence.Prepared = append(fence.Prepared, jlite.PreparedTransfer{Key: h.Key, Stream: stream, Revision: h.Revision, Members: h.Members})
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
	i, err := preparedPart(d, p, database)
	if err != nil {
		return d, 0, err
	}
	part := d.Parts[i]
	if part.PrepareToken == "" || part.Placement.Revision != ref.Revision || len(p.Candidates) != 1 || p.Candidates[0].Node != p.Successor {
		return d, 0, engine.ErrTxInvariant
	}
	return d, i, nil
}

// preparedPart finds the part of the decided transaction d that the owner
// whose grant p ended prepared inside p's cut. The owner's vote may be
// missing only from an abort: it died before recording it.
func preparedPart(d txRecord, p jlite.Placement, database string) (int, error) {
	cut, err := engine.DecodeToken(p.FenceToken)
	if err != nil {
		return 0, err
	}
	i := slices.IndexFunc(d.Parts, func(part txPart) bool { return part.Placement.Namespace == p.Namespace })
	if i < 0 {
		return 0, engine.ErrTxInvariant
	}
	part := d.Parts[i]
	original := p
	original.FenceToken, original.Successor, original.Prepared, original.Revoked = "", "", nil, 0
	original.Revision = part.Placement.Revision
	original.OwnershipEpoch--
	if !reflect.DeepEqual(part.Placement, original) {
		return 0, engine.ErrTxInvariant
	}
	if part.PrepareToken == "" && d.Decision == txAbort {
		return i, nil
	}
	vote, err := engine.DecodeToken(part.PrepareToken)
	if err != nil || part.Database != database || vote.HistoryID != cut.HistoryID || vote.K > cut.K {
		return 0, engine.ErrTxInvariant
	}
	return i, nil
}

// resolveRevoked resolves every transaction a revoked owner left prepared
// inside its cut. Nobody listed them before the owner was lost, and a standby
// copy reports only how many there are, so the list comes from the promoted
// set. An undecided transaction aborts: the revoked owner's placement can no
// longer count toward a commit. The namespace serves nothing until this is
// done; the transaction worker then records the resolutions.
func (r *Runtime) resolveRevoked(ctx context.Context, db *zova.DB, p jlite.Placement, w *promotionWork) error {
	list, err := db.PreparedTransactions()
	if err != nil {
		return engine.TxNativeError(err)
	}
	if len(list) == 0 {
		return nil
	}
	state, err := engine.ReadState(db)
	if err != nil {
		return err
	}
	if state.DatabaseID != w.database || state.Namespace != p.Namespace || state.Owner != p.Owner || state.NodeID != p.Owner {
		return jlite.ErrIdentityMismatch
	}
	site, err := bindTxSite(ctx, r)
	if err != nil {
		return err
	}
	// Main's request sequence advances with each committed batch that
	// changes main.
	decided, sequence := make([]txRecord, len(list)), state.Sequence
	for i, x := range list {
		if !x.Installed {
			return engine.ErrTxInvariant
		}
		d, err := site.abortUndecided(ctx, hex.EncodeToString(x.XID[:]))
		if err != nil {
			return err
		}
		if d.Decision == "" {
			return errTxPending
		}
		j, err := preparedPart(d, p, w.database)
		if err != nil {
			return err
		}
		if d.Complete || d.Parts[j].Resolved {
			return engine.ErrTxInvariant
		}
		members := jlite.WriteRequest{Mutations: d.Parts[j].Mutations}.Members()
		if d.Decision == txCommit && slices.Contains(members, jlite.StoreSpec{}) {
			sequence++
		}
		decided[i] = d
	}
	// Record the resulting sequence before resolving, so an interrupted
	// attempt recognizes a commit it already applied.
	if w.sequence != state.Sequence && w.sequence != sequence {
		return jlite.ErrIdentityMismatch
	}
	if err = engine.ExecuteSQL(r.controller.db, "UPDATE promotion_work SET sequence=? WHERE namespace=?", int64(sequence), p.Namespace); err != nil {
		return err
	}
	w.sequence = sequence
	for _, d := range decided {
		decision, want := zova.PreparedAbort, zova.PreparedOutcomeAborted
		if d.Decision == txCommit {
			decision, want = zova.PreparedCommit, zova.PreparedOutcomeCommitted
		}
		resolved, err := db.ResolvePrepared(d.ID, decision)
		if err != nil {
			return engine.TxNativeError(err)
		}
		if resolved.Outcome != want {
			return engine.ErrTxInvariant
		}
	}
	return nil
}

// inherited returns this node's writer and placement if it owns part p's
// namespace in a later lineage than the one p pinned, else a nil node. A
// deleted placement without a node means this node's later lineage deleted
// the namespace.
func (t *txSite) inherited(ctx context.Context, p txPart) (*Node, jlite.Placement, error) {
	n, failure := t.r.node(p.Placement.Namespace)
	if errors.Is(failure, jlite.ErrNotAssigned) || failure == nil && (n.writer == nil || n.epoch <= p.Placement.OwnershipEpoch) {
		return nil, jlite.Placement{}, nil
	}
	current, err := t.r.Placement(ctx, p.Placement.Namespace)
	if err != nil {
		return nil, current, err
	}
	if current.Owner != t.r.cfg.NodeID || fenced(current) && !current.Deleted || current.Grant == nil || current.OwnershipEpoch <= p.Placement.OwnershipEpoch {
		return nil, jlite.Placement{}, nil
	}
	if current.Deleted {
		return nil, current, nil
	}
	if failure != nil {
		return nil, current, failure
	}
	if n.link.revision != current.Revision {
		return nil, current, jlite.ErrPlacementConflict
	}
	return n, current, nil
}

// recordInherited records the resolution of part i of d, which an earlier
// owner of the namespace left unrecorded. That owner applied it before its
// cut, this node's promotion did, or it never prepared and the transaction
// aborted. A transaction coordinated by that owner, or by the one this node
// replaced, is taken over, since nobody else would finish it. It reports
// whether it wrote the record.
func (t *txSite) recordInherited(ctx context.Context, d txRecord, i int, n *Node, current jlite.Placement) (bool, error) {
	part := &d.Parts[i]
	if wrote, err := t.takeInherited(ctx, d, i, current); wrote || err != nil || d.Decision == "" {
		// The coordinator aborts an undecided one: the pinned placement is
		// superseded.
		return wrote, err
	}
	want := zova.PreparedOutcomeAborted
	if d.Decision == txCommit {
		want = zova.PreparedOutcomeCommitted
	}
	var outcome zova.PreparedOutcome
	err := n.writer.Locked(func(db *zova.DB) (err error) {
		outcome, err = db.PreparedOutcome(d.ID)
		return err
	})
	if err != nil {
		return false, engine.TxNativeError(err)
	}
	unprepared := outcome == zova.PreparedOutcomeUnknown && part.PrepareToken == ""
	if outcome != want && !unprepared {
		return false, engine.ErrTxInvariant
	}
	token, err := n.inheritedCut(current)
	if err != nil {
		return false, err
	}
	grant := *current.Grant
	part.Database, part.Resolved, part.ResolutionToken, part.ResolutionGrant = grant.Database, true, token, &grant
	_, err = t.append(ctx, d)
	return true, err
}

// takeInherited takes over an inherited transaction that the owner of its
// part i, or the owner this node replaced, coordinated. It reports whether it
// did.
func (t *txSite) takeInherited(ctx context.Context, d txRecord, i int, current jlite.Placement) (bool, error) {
	if d.Coordinator == t.r.cfg.NodeID || d.Coordinator != d.Parts[i].Placement.Owner && d.Coordinator != current.Grant.Source {
		return false, nil
	}
	_, err := t.takeover(ctx, d.key(), d.revision)
	return true, err
}

// inheritedCut returns a cut of this owner's history that every replica
// received, or errTxPending. Every cut covers what promotion resolved before
// the history began, so the first one sampled is kept: later writes cannot
// move it out of the replicas' reach. The caller holds reconcile.
func (n *Node) inheritedCut(p jlite.Placement) (string, error) {
	if n.inherited == "" {
		token, err := n.ownerCut()
		if err != nil {
			return "", err
		}
		n.inherited = token
	}
	pos, err := engine.DecodeToken(n.inherited)
	if err != nil {
		return "", err
	}
	status, err := n.Status()
	if err != nil {
		return "", err
	}
	if status.DatabaseID != p.Grant.Database || pos.HistoryID != p.Grant.History {
		return "", engine.ErrTxInvariant
	}
	if p.Policy.Write != "local" {
		ok, err := confirmedAt(status, p.Policy, pos)
		if errors.Is(err, jlite.ErrPublicationGap) {
			// The bootstrap carried this cut. Wait for one published on
			// its own.
			n.inherited = ""
			return "", errTxPending
		}
		if err != nil {
			return "", err
		}
		if !ok {
			return "", errTxPending
		}
	}
	if !receivedByReplicas(status, p, pos.K) {
		return "", errTxPending
	}
	return n.inherited, nil
}

func receivedByReplicas(s jlite.NodeStatus, p jlite.Placement, k uint64) bool {
	for _, node := range p.Replicas {
		if !slices.ContainsFunc(s.Standbys, func(a jlite.StandbyProgress) bool { return a.NodeID == node && a.Received >= k }) {
			return false
		}
	}
	return true
}

// Zova cannot enable a new history while a prepared member is held.
// Resolve every transfer on the promoted set before changing jlite_state.
// Main's request sequence advances with each committed batch that changes
// main. A store's ledger is part of the prepared batch itself.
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
		if slices.Contains(ref.Members, jlite.StoreSpec{}) {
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
	return token, receivedByReplicas(status, p, pos.K), nil
}
