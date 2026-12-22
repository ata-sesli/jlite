package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	nats "github.com/nats-io/nats.go"
	"jlite"
	"jlite/internal/engine"
)

// runFailover is automatic failover. It takes the operator's path: a
// nominated candidate revokes an owner that has been absent from the broker
// for FailoverAfter, or that has been unable to commit that long, then
// promotes itself from the revoked cut. An owner is unable to commit while
// its writer is stuck in one commit, or once Zova refuses to open its set.
// RevokeOwner fixes the cut and the placement update admits one successor,
// so candidates acting at once cannot produce two.
func (r *Runtime) runFailover() {
	defer r.retries.Done()
	ticker := time.NewTicker(max(min(r.options.FailoverAfter/4, time.Second), 10*time.Millisecond))
	defer ticker.Stop()
	absent := map[string]time.Time{}
	for {
		select {
		case <-r.stop:
			return
		case <-ticker.C:
			for _, a := range r.cfg.Namespaces {
				if err := r.failover(a.Namespace, absent); err != nil && !errors.Is(err, jlite.ErrNodeClosed) {
					r.mu.Lock()
					if n := r.nodes[a.Namespace]; n != nil {
						n.mu.Lock()
						n.status.PlacementError = "failover: " + err.Error()
						n.mu.Unlock()
					}
					r.mu.Unlock()
				}
			}
		}
	}
}

// failover takes one step for one namespace. absent records since when this
// node has found the owner missing or stalled.
func (r *Runtime) failover(name string, absent map[string]time.Time) error {
	ctx, cancel := context.WithTimeout(context.Background(), r.options.Broker.RequestTimeout)
	defer cancel()
	p, err := r.Placement(ctx, name)
	if err != nil {
		return err
	}
	self := r.cfg.NodeID
	nominated := slices.ContainsFunc(p.Candidates, func(m jlite.PromotionCandidate) bool { return m.Node == self })
	if !nominated || p.Owner == self || len(p.Prepared) != 0 || p.Successor != "" {
		delete(absent, name)
		return nil
	}
	if p.Revoked != 0 {
		// A revoked namespace without a successor: this node takes over if
		// it holds the cut, also after a restart between the two steps.
		delete(absent, name)
		if p.FenceToken == "" {
			return nil
		}
		_, err = r.promote(name, p.Revision)
		return err
	}
	if fenced(p) {
		delete(absent, name)
		return nil
	}
	since, seen := absent[name]
	switch present, stalled := r.nodePresent(ctx, p.Owner, name); {
	case stalled != 0:
		// The stall reports when the commit in flight began, or when Zova
		// first refused the set, so a busy owner whose commits each finish
		// is never counted absent.
		since = time.Now().Add(-stalled)
		absent[name] = since
	case present:
		delete(absent, name)
		return nil
	case !seen:
		absent[name] = time.Now()
		return nil
	}
	if time.Since(since) < r.options.FailoverAfter || !r.holdsCut(ctx, name) {
		return nil
	}
	// Promote rejects a successor whose remaining standbys cannot meet the
	// policy; revoking first would leave the namespace without an owner.
	if err = successorAssignment(p, self).ValidatePolicy(); err != nil {
		return err
	}
	if p, err = r.RevokeOwner(ctx, name, p.Revision); err != nil {
		return err
	}
	delete(absent, name)
	_, err = r.promote(name, p.Revision)
	return err
}

func (r *Runtime) promote(name string, revision uint64) (jlite.Placement, error) {
	ctx, cancel := context.WithTimeout(context.Background(), r.options.Broker.RequestTimeout)
	defer cancel()
	p, err := r.Promote(ctx, name, revision)
	if err == nil {
		r.metrics.failovers.Add(1)
	}
	return p, err
}

// nodePresent reports false only when the broker says nobody serves the
// node's subject. A timeout or this node's own lost connection proves
// nothing about the node. stalled is how long the node reports that it has
// been unable to commit to name, if it owns that namespace.
func (r *Runtime) nodePresent(ctx context.Context, node, name string) (present bool, stalled time.Duration) {
	nc := r.rpcConn()
	if nc == nil {
		return true, 0
	}
	data, err := json.Marshal(rpcCall{Version: jlite.ProtocolVersion, Ping: true, Namespace: name})
	if err != nil {
		return true, 0
	}
	m, err := nc.RequestWithContext(ctx, rpcSubject(node), data)
	if err != nil {
		return !errors.Is(err, nats.ErrNoResponders), 0
	}
	var reply rpcReply
	if json.Unmarshal(m.Data, &reply) != nil || reply.StalledMS <= 0 {
		return true, 0
	}
	return true, time.Duration(reply.StalledMS) * time.Millisecond
}

// stalled reports how long this node has been unable to commit to a
// namespace it owns: its writer is stuck in one commit, or Zova refuses to
// open its set. It is zero for a namespace this node does not own.
func (r *Runtime) stalled(name string) time.Duration {
	if name == "" {
		return 0
	}
	r.mu.RLock()
	since, refused := r.refused[name]
	r.mu.RUnlock()
	if refused {
		return time.Since(since)
	}
	n, err := r.node(name)
	if err != nil || n.writer == nil {
		return 0
	}
	return n.writer.Stalled()
}

// holdsCut reports whether this standby has received and applied the
// owner's last confirmed commit, the cut a revocation would fix. A candidate
// short of it does not revoke: it could not promote, and another candidate
// may hold the cut. Promote checks the cut again on the closed standby.
func (r *Runtime) holdsCut(ctx context.Context, name string) bool {
	_, head, err := r.authorityHead(ctx, name)
	if err != nil || head.Token == "" {
		return false
	}
	cut, err := engine.DecodeToken(head.Token)
	if err != nil {
		return false
	}
	s, err := r.Status(name)
	return err == nil && s.HistoryID == cut.HistoryID && s.Received == cut.K && s.Applied == cut.K
}
