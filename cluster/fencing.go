package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
)

// Epochs grow by one at every terminal record. The seed owner starts at its
// registration sequence; a successor starts at the epoch of the terminal
// record its grant replaced. No record can revive an earlier epoch.
func validEpoch(p jlite.Placement, registration uint64) bool {
	base := registration
	if g := p.Grant; g != nil {
		if g.Node != p.Owner || g.Identity != p.OwnerIdentity || g.Source == "" || g.Source == g.Node || g.Revision == 0 || g.Revision >= jlite.MaxSequence || !jlite.ValidID(g.Database) || !jlite.ValidID(g.History) {
			return false
		}
		cut, err := engine.DecodeToken(g.Cut)
		if err != nil || cut.HistoryID == g.History {
			return false
		}
		base = g.Epoch
	}
	if base == 0 || base >= jlite.MaxSequence-1 {
		return false
	}
	if len(p.Prepared) > maxHolds {
		return false
	}
	for i, ref := range p.Prepared {
		if ref.Revision == 0 || ref.Stream == "" || len(ref.Key) != 32 || len(ref.Members) == 0 ||
			slices.ContainsFunc(p.Prepared[:i], func(o jlite.PreparedTransfer) bool { return o.Key == ref.Key || shareMember(o.Members, ref.Members) }) {
			return false
		}
	}
	if p.Revoked != 0 {
		// A revoked record may name the standby promoting from its cut.
		if len(p.Prepared) != 0 || p.OwnershipEpoch != base+1 || p.FenceToken == "" && p.Successor != "" {
			return false
		}
		if p.FenceToken == "" {
			return true
		}
	} else if p.FenceToken == "" {
		// Only a successor carries its predecessor's prepared participant,
		// until the transaction completes.
		return p.Successor == "" && p.OwnershipEpoch == base && (len(p.Prepared) == 0 || p.Grant != nil)
	} else if p.OwnershipEpoch != base+1 || len(p.Prepared) != 0 && p.Successor == "" {
		return false
	}
	if p.Successor != "" {
		if _, err := successorOf(p, p.Successor, p.FenceToken); err != nil {
			return false
		}
	}
	_, err := engine.DecodeToken(p.FenceToken)
	return err == nil
}

func (n *Node) ownerCut() (token string, err error) {
	err = n.writer.Serving(func(db *zova.DB, _ engine.NamespaceSchema) (err error) {
		token, err = engine.WriterToken(db)
		return err
	})
	return token, err
}

// FenceOwner permanently retires a cooperative managed owner. It cannot
// fence an unreachable process and designates no successor.
func (r *Runtime) FenceOwner(ctx context.Context, name string, expected uint64) (jlite.Placement, error) {
	p, err := r.fenceOwner(ctx, name, expected, "")
	if err == nil {
		r.metrics.fences.Add(1)
	}
	return p, err
}

// Switchover permanently retires this owner, after Drain or DrainNamespace,
// and binds its final cut to target, a nominated standby that applied that
// cut. The target promotes itself when it next reconciles and starts a new
// history.
func (r *Runtime) Switchover(ctx context.Context, name, target string, expected uint64) (jlite.Placement, error) {
	if target == "" {
		return jlite.Placement{}, jlite.ErrInvalidConfig
	}
	p, err := r.fenceOwner(ctx, name, expected, target)
	if err == nil {
		r.metrics.switchovers.Add(1)
	}
	return p, err
}

func (r *Runtime) fenceOwner(ctx context.Context, name string, expected uint64, target string) (jlite.Placement, error) {
	if r.cluster == nil {
		return jlite.Placement{}, jlite.ErrStaticPlacement
	}
	r.reconcile.Lock()
	defer r.reconcile.Unlock()
	if r.closed {
		return jlite.Placement{}, jlite.ErrNodeClosed
	}
	if !r.drainedFor(name) {
		return jlite.Placement{}, jlite.ErrDrainRequired
	}
	ctx, cancel := context.WithTimeout(ctx, r.options.Broker.RequestTimeout)
	defer cancel()
	p, err := r.Placement(ctx, name)
	if err != nil {
		return jlite.Placement{}, err
	}
	if p.Owner != r.cfg.NodeID {
		return p, jlite.ErrNotOwner
	}
	if fenced(p) {
		return p, jlite.ErrOwnerFenced
	}
	if expected != p.Revision {
		return p, jlite.ErrPlacementConflict
	}
	if len(p.Prepared) != 0 {
		return p, engine.ErrTxHeld
	}
	n, err := r.node(name)
	if err != nil {
		return p, err
	}
	if n.link.revision != expected || p.OwnershipEpoch != n.epoch {
		return p, jlite.ErrPlacementConflict
	}
	holds, err := r.controller.txHolds(name)
	if err != nil {
		return p, err
	}
	if len(holds) != 0 && target == "" {
		return p, engine.ErrTxHeld
	}
	if err = n.checkPrepared(holds); err != nil {
		return p, err
	}
	token, err := n.ownerCut()
	if err != nil {
		return p, err
	}
	pos, err := engine.DecodeToken(token)
	if err != nil {
		return p, err
	}
	for {
		n.mu.Lock()
		published, changed := n.status.Published, n.link.changed.Wait()
		n.mu.Unlock()
		if published >= pos.K {
			break
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return p, ctx.Err()
		}
	}
	if target != "" {
		if err = r.checkSuccessor(ctx, n, p, token, target); err != nil {
			return p, err
		}
	}
	intent := p
	intent.FenceToken = token
	intent.Successor = target
	intent.OwnershipEpoch++
	if len(holds) != 0 {
		if err = r.pinPrepared(ctx, n, &intent, holds); err != nil {
			return p, err
		}
	}
	if err = r.detach(name); err != nil {
		return p, err
	}
	// Close the writer first, then make the local prohibition durable before
	// publishing any revocation. From here a lost response cannot reopen it.
	if err = r.controller.recordFence(intent, r.cfg.NodeID); err != nil {
		return p, err
	}
	// The namespace left this runtime: requests for it forward again.
	r.mu.Lock()
	delete(r.drains, name)
	r.mu.Unlock()
	if err = r.syncNamespace(name); err != nil {
		return jlite.Placement{}, err
	}
	confirmed, err := r.Placement(ctx, name)
	if err != nil {
		return jlite.Placement{}, err
	}
	if confirmed.FenceToken != token || confirmed.Successor != target || confirmed.OwnershipEpoch != intent.OwnershipEpoch || confirmed.Revision <= expected {
		return jlite.Placement{}, jlite.ErrPlacementConflict
	}
	return confirmed, nil
}

// The first terminal record of self's own grant is permanent. A record of
// another owner gives way to self's own or to any later terminal record.
func (c *controller) recordFence(p jlite.Placement, self string) error {
	data, err := json.Marshal(p)
	if err != nil {
		return err
	}
	old, err := c.fence(p.Namespace)
	if err != nil {
		return err
	}
	switch {
	case !fenced(old):
		return engine.ExecuteSQL(c.db, "INSERT INTO owner_fences VALUES(?,?)", p.Namespace, string(data))
	case old.Owner != self && (p.Owner == self || p.Revision > old.Revision):
		return engine.ExecuteSQL(c.db, "UPDATE owner_fences SET intent=? WHERE namespace=?", string(data), p.Namespace)
	}
	return nil
}

func (c *controller) fence(name string) (p jlite.Placement, err error) {
	s, err := engine.PrepareSQL(c.db, "SELECT intent FROM owner_fences WHERE namespace=?", name)
	if err != nil {
		return p, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil || step == zova.StepDone {
		return p, err
	}
	data, ok, err := s.ColumnText(0)
	if err != nil || !ok || json.Unmarshal([]byte(data), &p) != nil || p.Namespace != name || !fenced(p) || p.Revision == 0 {
		return jlite.Placement{}, errors.Join(jlite.ErrIdentityMismatch, err)
	}
	return p, nil
}

// Recovery may retry only the original CAS against its exact predecessor.
// Once its own grant ended, a node never serves that lineage again: a later
// lineage's placement detaches it, or, when it lists the node as a standby,
// sets the old copy aside and rejoins it as a new standby.
func (r *Runtime) reconcileFence(ctx context.Context, s jetstream.Stream, p jlite.Placement) error {
	self := r.cfg.NodeID
	intent, err := r.controller.fence(p.Namespace)
	if err != nil {
		return err
	}
	if fenced(intent) && intent.Owner == self {
		switch {
		case !fenced(p) && p.Owner == self:
			previous := intent
			previous.FenceToken = ""
			previous.Successor = ""
			previous.Prepared = nil
			previous.Revoked = 0
			previous.OwnershipEpoch--
			if intent.Revoked != 0 || !reflect.DeepEqual(previous, p) {
				return jlite.ErrOwnerFenced
			}
			if err = r.detach(p.Namespace); err != nil {
				return err
			}
			// End the chain at the drained cut before publishing the fence.
			// A revocation that won the race keeps its own, earlier cut.
			_, end, e := r.revoke(ctx, authorityGrant{namespace: p.Namespace, owner: p.Owner, identity: p.OwnerIdentity, epoch: p.OwnershipEpoch})
			if e != nil {
				return e
			}
			if !sameCut(end.Token, intent.FenceToken) {
				return jlite.ErrOwnerFenced
			}
			if p, err = r.storePlacement(ctx, s, intent); err != nil {
				return err
			}
			fallthrough
		case fenced(p) && p.Owner == self && p.Revoked == 0:
			intent.Revision = p.Revision
			if !reflect.DeepEqual(intent, p) {
				return jlite.ErrOwnerFenced
			}
		case fenced(p) && p.Owner == self:
			// The same revocation, possibly naming the standby that
			// promotes from its cut.
			if intent.Revoked != 0 && p.Revoked != intent.Revoked {
				return jlite.ErrOwnerFenced
			}
		case p.Revision <= intent.Revision || p.Owner == self:
			// A placement can never reauthorize the retired writer.
			return jlite.ErrOwnerFenced
		case !fenced(p) && p.Hosts(self):
			// A later lineage lists this node as a standby.
			if err = r.rejoin(ctx, p.Namespace); err != nil {
				return err
			}
		}
	} else if fenced(p) {
		if err = r.controller.recordFence(p, self); err != nil {
			return err
		}
	} else if p.Owner != self && p.Hosts(self) {
		// An owner that missed its own terminal record, or a rejoin
		// interrupted after the fence was forgotten.
		owned, err := r.controller.formerOwner(p.Namespace, self)
		if err != nil {
			return err
		}
		if owned {
			if err = r.rejoin(ctx, p.Namespace); err != nil {
				return err
			}
		}
	}
	return r.applyPlacement(p)
}
