package jlite

import (
	"context"
	"encoding/base64"
	"errors"
	"slices"
	"strconv"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

// RequestWindow is part of the on-disk request identity contract. Each epoch
// admits at most this many writes. Once a row is pruned its epoch is closed.
const RequestWindow = 65536

var (
	ErrRequestEpoch      = errors.New("request epoch expired or not yet open")
	ErrObsoleteHistory   = errors.New("commit token belongs to an obsolete or different history")
	ErrTokenUnavailable  = errors.New("local commit succeeded but its commit token is unavailable")
	ErrDurabilityTimeout = errors.New("local commit succeeded but requested durability was not confirmed in time")
	ErrPublicationGap    = errors.New("bootstrap recovery skipped the requested envelope")
)

func (r WriteRequest) requestKey() string {
	if r.RequestEpoch == 0 {
		return r.RequestID
	}
	// Valid client IDs cannot contain a dot. Epoch zero retains the original keys.
	return strconv.FormatUint(r.RequestEpoch, 10) + "." + r.RequestID
}

func tokenError(err error) error {
	var ze *zova.Error
	if errors.As(err, &ze) {
		switch ze.Status {
		case zova.StatusReplicationHistoryInvalidated, zova.StatusReplicationHistoryDiscontinuity, zova.StatusReplicationHistoryMismatch:
			return errors.Join(ErrObsoleteHistory, err)
		}
	}
	return err
}

// Finish outside the transaction, still under the writer lock. A retry may
// get a later covering cut. It never reapplies a retained request.
func (w *Writer) finishCommit(out []writeOutcome) {
	var encoded string
	var err error
	if w.managed {
		var token zova.CommitToken
		token, err = w.db.CommitToken()
		if err == nil {
			encoded = base64.RawURLEncoding.EncodeToString(token[:])
		} else {
			err = errors.Join(ErrTokenUnavailable, tokenError(err))
		}
	}
	for i := range out {
		if out[i].err != nil {
			continue
		}
		out[i].result.Acknowledged = "local"
		out[i].result.CommitToken = encoded
		out[i].err = err
	}
}

func parseToken(s string) (zova.CommitToken, error) {
	if len(s) != base64.RawURLEncoding.EncodedLen(zova.CommitTokenLen) {
		return zova.CommitToken{}, ErrInvalidRequest
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(s)
	if err != nil {
		return zova.CommitToken{}, ErrInvalidRequest
	}
	t, err := zova.CommitTokenFromBytes(raw)
	if err != nil {
		return t, errors.Join(ErrInvalidRequest, err)
	}
	return t, nil
}

func decodeToken(s string) (zova.ReplicationPosition, error) {
	t, err := parseToken(s)
	if err != nil {
		return zova.ReplicationPosition{}, err
	}
	return t.Position()
}

// StandbyProgress is the latest validated native report for one assigned node.
type StandbyProgress struct {
	Identity          string `json:",omitempty"`
	NodeID            string
	Received, Applied uint64
}

// Called by the sole replication worker. Publish immutable snapshots so clients
// never race the worker's map or count the same node twice.
func (n *Node) observeProgress() {
	l := n.link
	n.mu.Lock()
	defer n.mu.Unlock()
	reports := make([]StandbyProgress, 0, len(l.replicas))
	for _, id := range l.replicas {
		a, ok := l.acks[id]
		if ok && a.Created == l.binding.Created && a.History == l.binding.History {
			reports = append(reports, StandbyProgress{NodeID: id, Identity: a.Identity, Received: a.Received, Applied: a.Applied})
		}
	}
	if n.status.Published == l.number && n.status.SkippedThrough == l.binding.SkippedThrough && slices.Equal(n.status.Standbys, reports) {
		return
	}
	n.status.Standbys = reports
	n.status.Published = l.number
	n.status.SkippedThrough = l.binding.SkippedThrough
	close(l.changed)
	l.changed = make(chan struct{})
}

func (s NodeStatus) confirmed(p NamespacePolicy, pos zova.ReplicationPosition) (bool, error) {
	if pos.HistoryID != s.HistoryID {
		return false, ErrObsoleteHistory
	}
	if p.Write == "published" {
		if pos.K <= s.SkippedThrough {
			return false, ErrPublicationGap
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

func (n *Node) waitDurability(ctx context.Context, p NamespacePolicy, token string) error {
	pos, err := decodeToken(token)
	if err != nil {
		return err
	}
	timeout := time.Duration(p.TimeoutMS) * time.Millisecond
	if timeout == 0 {
		timeout = 3 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		n.mu.Lock()
		ok, err := n.status.confirmed(p, pos)
		changed := n.link.changed
		n.mu.Unlock()
		if err != nil || ok {
			return err
		}
		select {
		case <-changed:
		case <-n.writer.stop:
			return ErrNodeClosed
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.Canceled) {
				return ctx.Err()
			}
			return errors.Join(ErrDurabilityTimeout, ctx.Err())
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
		return ErrNotStandby
	}
	t, err := parseToken(encoded)
	if err != nil {
		return err
	}
	for {
		n.mu.Lock()
		if n.status.Closing {
			n.mu.Unlock()
			return ErrNodeClosed
		}
		reached, err := n.link.standby.Wait(t, which, 0)
		changed := n.link.changed
		n.mu.Unlock()
		if err != nil || reached {
			return tokenError(err)
		}
		select {
		case <-changed:
		case <-n.link.done:
			return ErrNodeClosed
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
