package cluster

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/engine"
)

type NodeOptions struct {
	// RefreshBytes can lower the default 256 MiB envelope stream refresh threshold.
	RefreshBytes uint64
	Writer       jlite.WriterOptions
	Broker       jlite.ConnectionOptions
	// FailoverAfter enables automatic failover on a managed node: after the
	// owner has had no broker presence this long, a nominated candidate
	// holding its confirmed cut revokes it and promotes itself. Zero
	// disables it.
	FailoverAfter time.Duration
	// writerMetrics is the runtime's writer counters.
	writerMetrics *engine.WriterMetrics
}

func DefaultNodeOptions() NodeOptions {
	return NodeOptions{Writer: jlite.DefaultWriterOptions(), Broker: jlite.ConnectionOptions{RequestTimeout: 5 * time.Second}}
}

// Node hosts a local namespace. Replicated nodes are opened by Runtime.
type Node struct {
	epoch     uint64
	mu        sync.Mutex
	writer    *engine.Writer
	link      *replicationLink
	status    jlite.NodeStatus
	closeOnce sync.Once
	closeErr  error
	authEnd   error
	// tracked is set once the change publisher reconciled native tracking,
	// at the writer's trackedRevision.
	tracked         bool
	trackedRevision uint64
	// inherited is the cut that covers what this owner's promotion resolved,
	// guarded by Runtime.reconcile.
	inherited string
	// A standby's schema, parsed from schemaRaw, its replica's state.
	schemaMu  sync.Mutex
	schema    engine.NamespaceSchema
	schemaRaw string
	// unresolved holds this owner's prepared transactions, by key.
	txMu       sync.Mutex
	unresolved map[string]txState
}

func OpenNode(path, namespace string, cfg jlite.Config, o NodeOptions) (*Node, error) {
	a, err := cfg.Assignment(namespace)
	if err != nil {
		return nil, err
	}
	if !a.Hosts(cfg.NodeID) {
		return nil, jlite.ErrNotAssigned
	}
	if len(a.Replicas) != 0 {
		return nil, jlite.ErrReplicationUnavailable
	}
	w, err := engine.OpenWriter(path, namespace, cfg, o.Writer, o.writerMetrics, false)
	if err != nil {
		return nil, err
	}
	return &Node{epoch: jlite.OwnershipEpoch, writer: w, status: jlite.NodeStatus{OwnershipEpoch: jlite.OwnershipEpoch, NodeID: cfg.NodeID, Namespace: namespace, Role: "owner"}}, nil
}

func (n *Node) Write(ctx context.Context, r jlite.WriteRequest) (jlite.WriteResult, error) {
	if n.writer == nil {
		return jlite.WriteResult{}, jlite.ErrNotOwner
	}
	if r.OwnershipEpoch != 0 && r.OwnershipEpoch != n.epoch {
		return jlite.WriteResult{}, jlite.ErrOwnershipEpoch
	}
	if n.revoked() {
		return jlite.WriteResult{}, jlite.ErrOwnerRevoked
	}
	result, err := n.writer.Write(ctx, r)
	if errors.Is(err, jlite.ErrWriterClosed) {
		return jlite.WriteResult{}, jlite.ErrNodeClosed
	}
	if err == nil {
		err = n.settle(ctx, &result)
	}
	return result, err
}

// settle waits after a local commit. Three separate facts: the local
// commit, its authoritative confirmation, and the policy's durability
// acknowledgement. One deadline covers the last two.
func (n *Node) settle(ctx context.Context, result *jlite.WriteResult) error {
	if n.link == nil {
		return nil
	}
	p := n.link.policy
	timeout := time.Duration(p.TimeoutMS) * time.Millisecond
	if timeout == 0 {
		timeout = 3 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if n.link.auth != nil {
		pos, err := engine.DecodeToken(result.CommitToken)
		if err != nil {
			return err
		}
		if err = n.waitConfirmed(ctx, pos); err != nil {
			return err
		}
		result.Confirmed = true
	}
	if p.Write != "local" {
		if err := n.waitDurability(ctx, p, result.CommitToken); err != nil {
			return err
		}
		result.Acknowledged = p.Write
	}
	return nil
}

// revoked reports an owner that can no longer confirm. It may hold local
// commits that are not authoritative, so it serves nothing.
func (n *Node) revoked() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.writer != nil && n.status.Revoked
}

func (n *Node) Get(r jlite.ReadRequest) (jlite.ReadResult, error) {
	if r.OwnershipEpoch != 0 && r.OwnershipEpoch != n.epoch {
		return jlite.ReadResult{}, jlite.ErrOwnershipEpoch
	}
	if n.revoked() {
		return jlite.ReadResult{}, jlite.ErrOwnerRevoked
	}
	var result jlite.ReadResult
	var err error
	if n.writer == nil {
		if err = n.admitStandbyRead(r); err != nil {
			return result, err
		}
		// Reads run in parallel on the standby's pool, outside n.mu.
		err = n.link.read(func(db *zova.DB) error {
			state, err := engine.ReadState(db)
			if err != nil {
				return err
			}
			// Wait before naming tables: a table can arrive with the main
			// sequence the caller waits for. Stores count their own.
			if r.Table != "" && state.Sequence < r.MinSequence {
				result.AppliedSequence = state.Sequence
				return jlite.ErrNotApplied
			}
			s, err := n.replicaSchema(state.Schema)
			if err != nil {
				return err
			}
			// A store added to the namespace arrives with the cut that
			// adds it, before any write to it. A removed one fails below.
			if st := engine.ReadMember(r); st.Role != "" && r.MinSequence > 0 && !slices.Contains(s.Stores, st) && !slices.Contains(s.Removed, st) {
				return jlite.ErrNotApplied
			}
			result, err = engine.ReadLocal(db, s, r, n.link.cfg.Limits)
			return err
		})
	} else {
		result, err = n.writer.Get(r)
	}
	if errors.Is(err, jlite.ErrWriterClosed) {
		return jlite.ReadResult{}, jlite.ErrNodeClosed
	}
	if err == nil && result.AppliedSequence < r.MinSequence {
		return jlite.ReadResult{AppliedSequence: result.AppliedSequence}, jlite.ErrNotApplied
	}
	return result, err
}

// Read watches local commits. Capture the signal before reading so an
// intervening commit can never leave a waiter asleep.
func (n *Node) Read(ctx context.Context, r jlite.ReadRequest) (jlite.ReadResult, error) {
	for {
		var changed, stop <-chan struct{}
		if n.writer != nil {
			changed, stop = n.writer.Changes(), n.writer.Stopped()
		} else {
			n.mu.Lock()
			changed, stop = n.link.changed.Wait(), n.link.done
			n.mu.Unlock()
		}
		result, err := n.Get(r)
		if !errors.Is(err, jlite.ErrNotApplied) {
			return result, err
		}
		select {
		case <-changed:
		case <-stop:
			return jlite.ReadResult{}, jlite.ErrNodeClosed
		case <-ctx.Done():
			return result, errors.Join(jlite.ErrNotApplied, ctx.Err())
		}
	}
}

func (n *Node) Status() (jlite.NodeStatus, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	s, err := n.status, n.closeErr
	if !s.Closing {
		s, err = n.snapshotLocked()
	}
	s.Standbys = append([]jlite.StandbyProgress(nil), s.Standbys...)
	return s, err
}

// admitStandbyRead checks a standby read and its commit token under n.mu,
// which also serializes the standby handle.
func (n *Node) admitStandbyRead(r jlite.ReadRequest) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.status.Closing {
		return jlite.ErrNodeClosed
	}
	if r.Namespace != n.status.Namespace {
		return jlite.ErrUnknownNamespace
	}
	if err := n.link.cfg.ValidateRead(r); err != nil {
		return err
	}
	if r.CommitToken == "" {
		return nil
	}
	t, err := engine.ParseToken(r.CommitToken)
	if err != nil {
		return err
	}
	reached, err := n.link.standby.Wait(t, zova.StandbyApplied, 0)
	if err != nil {
		return engine.TokenError(err)
	}
	if !reached {
		return jlite.ErrNotApplied
	}
	return nil
}

func (n *Node) snapshotLocked() (jlite.NodeStatus, error) {
	if n.writer == nil {
		var state engine.WriterState
		var schema engine.NamespaceSchema
		err := n.link.read(func(db *zova.DB) (err error) {
			if state, err = engine.ReadState(db); err == nil {
				schema, err = n.replicaSchema(state.Schema)
			}
			if err == nil {
				n.status.Stores, err = engine.ReadStoreProgress(db, schema)
			}
			return err
		})
		n.status.SchemaVersion = schema.Version
		if err == nil {
			err = n.storageLocked()
		}
		n.status.RequestEpoch = state.Sequence / jlite.RequestWindow
		n.status.DatabaseID, n.status.LocalSequence = state.DatabaseID, state.Sequence
		n.status.Ready = !n.status.Closing && err == nil
		return n.status, err
	}
	ws, err := n.writer.Status(n.link != nil)
	s := &n.status
	if err == nil {
		if n.link != nil {
			st := ws.Replication
			s.RetainedBytes, s.CopyLagBytes, s.HistoryHead = st.RetainedBytes, st.CopyLagBytes, st.LastK
		}
		s.Stores = ws.Stores
		err = n.storageLocked()
	}
	s.RequestEpoch = ws.State.Sequence / jlite.RequestWindow
	s.DatabaseID, s.LocalSequence = ws.State.DatabaseID, ws.State.Sequence
	s.Draining = ws.Draining
	s.SchemaVersion = ws.SchemaVersion
	s.PendingOperations, s.PendingBytes = ws.PendingOperations, ws.PendingBytes
	s.Ready = !s.Closing && ws.Failed == nil && err == nil
	if ws.Failed != nil {
		s.Blocked = ws.Failed.Error()
	}
	return *s, err
}

// storageLocked samples the set's size and free space. The caller holds n.mu.
func (n *Node) storageLocked() (err error) {
	path := n.pathLocked()
	if n.status.DiskBytes, err = setBytes(path); err == nil {
		n.status.FreeBytes, err = freeBytes(path)
	}
	return err
}

// Close stops admission and drains accepted writes before taking final status.
func (n *Node) Close() error {
	n.closeOnce.Do(func() {
		if n.writer != nil {
			n.writer.Quiesce()
		}
		if n.link != nil {
			n.link.cancel()
			<-n.link.done
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		n.status.Closing = true
		_, err := n.snapshotLocked()
		if n.link != nil {
			err = errors.Join(err, n.link.close())
		}
		if n.writer != nil {
			err = errors.Join(err, n.writer.Close())
		}
		n.closeErr = err
	})
	return n.closeErr
}
