package cluster

import (
	"context"
	"errors"
	"slices"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/engine"
)

// Called by the sole replication worker. Publish immutable snapshots so clients
// never race the worker's map or count the same node twice.
func (n *Node) observeProgress() {
	l := n.link
	n.mu.Lock()
	defer n.mu.Unlock()
	reports := make([]jlite.StandbyProgress, 0, len(l.replicas))
	for _, id := range l.replicas {
		a, ok := l.acks[id]
		if ok && a.Created == l.binding.Created && a.History == l.binding.History {
			reports = append(reports, jlite.StandbyProgress{NodeID: id, Identity: a.Identity, Received: a.Received, Applied: a.Applied})
		}
	}
	if n.status.Published == l.number && n.status.SkippedThrough == l.binding.SkippedThrough && slices.Equal(n.status.Standbys, reports) {
		return
	}
	n.status.Standbys = reports
	n.status.Published = l.number
	n.status.SkippedThrough = l.binding.SkippedThrough
	l.changed.Fire()
}

func confirmedAt(s jlite.NodeStatus, p jlite.NamespacePolicy, pos zova.ReplicationPosition) (bool, error) {
	if pos.HistoryID != s.HistoryID {
		return false, jlite.ErrObsoleteHistory
	}
	if p.Write == "published" {
		if pos.K <= s.SkippedThrough {
			return false, jlite.ErrPublicationGap
		}
		return s.Published >= pos.K, nil
	}
	count := 0
	for _, a := range s.Standbys {
		k := a.Received
		if p.Write == "applied" {
			k = a.Applied
		}
		if k >= pos.K {
			count++
		}
	}
	return count >= p.RequiredStandbys, nil
}

func (n *Node) waitDurability(ctx context.Context, p jlite.NamespacePolicy, token string) error {
	pos, err := engine.DecodeToken(token)
	if err != nil {
		return err
	}
	for {
		n.mu.Lock()
		ok, err := confirmedAt(n.status, p, pos)
		changed := n.link.changed.Wait()
		n.mu.Unlock()
		if err != nil || ok {
			return err
		}
		select {
		case <-changed:
		case <-n.writer.Stopped():
			return jlite.ErrNodeClosed
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.Canceled) {
				return ctx.Err()
			}
			return errors.Join(jlite.ErrDurabilityTimeout, ctx.Err())
		}
	}
}

// WaitReceived waits for local durable receipt on a standby. Reads can still lag.
func (r *Runtime) WaitReceived(ctx context.Context, namespace, token string) error {
	return r.waitStandby(ctx, namespace, token, zova.StandbyReceived)
}

// WaitApplied waits for local visibility on a standby.
func (r *Runtime) WaitApplied(ctx context.Context, namespace, token string) error {
	return r.waitStandby(ctx, namespace, token, zova.StandbyApplied)
}

func (r *Runtime) waitStandby(ctx context.Context, namespace, encoded string, which zova.StandbyPosition) error {
	n, err := r.assignedNode(ctx, namespace)
	if err != nil {
		return err
	}
	if n.writer != nil {
		return jlite.ErrNotStandby
	}
	t, err := engine.ParseToken(encoded)
	if err != nil {
		return err
	}
	for {
		n.mu.Lock()
		if n.status.Closing {
			n.mu.Unlock()
			return jlite.ErrNodeClosed
		}
		reached, err := n.link.standby.Wait(t, which, 0)
		changed := n.link.changed.Wait()
		n.mu.Unlock()
		if err != nil || reached {
			return engine.TokenError(err)
		}
		select {
		case <-changed:
		case <-n.link.done:
			return jlite.ErrNodeClosed
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
