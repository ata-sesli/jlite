package jlite

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

var (
	ErrNotStandby  = errors.New("local node is not a standby")
	ErrNodeClosed  = errors.New("node is closed")
	ErrNodeBlocked = errors.New("namespace is blocked")
	ErrNotApplied  = errors.New("local state has not reached the requested sequence")
)

type NodeOptions struct {
	// RefreshBytes can lower the default 256 MiB envelope stream refresh threshold.
	RefreshBytes uint64
	Writer       WriterOptions
	Broker       ConnectionOptions
	// FailoverAfter enables automatic failover on a managed node: after the
	// owner has had no broker presence this long, a nominated candidate
	// holding its confirmed cut revokes it and promotes itself. Zero
	// disables it.
	FailoverAfter time.Duration
}

func DefaultNodeOptions() NodeOptions {
	return NodeOptions{Writer: DefaultWriterOptions(), Broker: ConnectionOptions{RequestTimeout: 5 * time.Second}}
}

// Ready describes the local database only.
type NodeStatus struct {
	Draining bool `json:",omitempty"`
	// SchemaVersion is the namespace's schema version as this node holds it.
	SchemaVersion      uint64 `json:",omitempty"`
	OwnershipEpoch     uint64
	PlacementError     string `json:",omitempty"`
	AssignmentRevision uint64 `json:",omitempty"`
	RequestEpoch       uint64
	Standbys           []StandbyProgress `json:",omitempty"`
	SkippedThrough     uint64            `json:",omitempty"`
	NodeID             string
	Namespace          string
	Role               string
	DatabaseID         string
	LocalSequence      uint64
	PendingOperations  int
	PendingBytes       int
	Ready              bool
	Closing            bool
	BootstrapCut       uint64
	RetainedBytes      uint64
	CopyLagBytes       uint64
	HistoryID          string
	// HistoryHead is the owner's last commit durable in its replication
	// history.
	HistoryHead uint64 `json:",omitempty"`
	Published   uint64
	// Confirmed is the last local commit the owner made authoritative.
	Confirmed uint64 `json:",omitempty"`
	// Revoked reports that this owner can no longer confirm commits.
	Revoked   bool `json:",omitempty"`
	Received  uint64
	Applied   uint64
	LastError string
	Blocked   string
	// Tracking reports the owner's tracked tables.
	Tracking []TrackingProgress `json:",omitempty"`
	// Stores reports each store's request ledger. A store write carries
	// its store's request epoch, not RequestEpoch.
	Stores []StoreProgress `json:",omitempty"`
	// DiskBytes is the size of the namespace's database set: main, stores,
	// their WAL files and its replication history. FreeBytes is what its
	// file system has left for this process.
	DiskBytes uint64 `json:",omitempty"`
	FreeBytes uint64 `json:",omitempty"`
	// TransportBytes is the owner's JetStream backlog: its replication and
	// bootstrap streams, sampled about once a second.
	TransportBytes uint64 `json:",omitempty"`
}

// Node hosts a local namespace. Replicated nodes are opened by Runtime.
type Node struct {
	epoch     uint64
	mu        sync.Mutex
	writer    *Writer
	link      *replicationLink
	status    NodeStatus
	closeOnce sync.Once
	closeErr  error
	authEnd   error
	// tracked is set once the change publisher reconciled native tracking,
	// at the writer's trackedRevision.
	tracked         bool
	trackedRevision uint64
	// A standby's schema, parsed from schemaRaw, its replica's state.
	schemaMu  sync.Mutex
	schema    namespaceSchema
	schemaRaw string
}

func OpenNode(path, namespace string, cfg Config, o NodeOptions) (*Node, error) {
	a, err := cfg.assignment(namespace)
	if err != nil {
		return nil, err
	}
	if !a.hosts(cfg.NodeID) {
		return nil, ErrNotAssigned
	}
	if len(a.Replicas) != 0 {
		return nil, ErrReplicationUnavailable
	}
	w, err := OpenWriter(path, namespace, cfg, o.Writer)
	if err != nil {
		return nil, err
	}
	return &Node{epoch: OwnershipEpoch, writer: w, status: NodeStatus{OwnershipEpoch: OwnershipEpoch, NodeID: cfg.NodeID, Namespace: namespace, Role: "owner"}}, nil
}

func (n *Node) Write(ctx context.Context, r WriteRequest) (WriteResult, error) {
	if n.writer == nil {
		return WriteResult{}, ErrNotOwner
	}
	if r.OwnershipEpoch != 0 && r.OwnershipEpoch != n.epoch {
		return WriteResult{}, ErrOwnershipEpoch
	}
	if n.revoked() {
		return WriteResult{}, ErrOwnerRevoked
	}
	result, err := n.writer.Write(ctx, r)
	if errors.Is(err, ErrWriterClosed) {
		return WriteResult{}, ErrNodeClosed
	}
	if err == nil {
		err = n.settle(ctx, &result)
	}
	return result, err
}

// settle waits after a local commit. Three separate facts: the local
// commit, its authoritative confirmation, and the policy's durability
// acknowledgement. One deadline covers the last two.
func (n *Node) settle(ctx context.Context, result *WriteResult) error {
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
		pos, err := decodeToken(result.CommitToken)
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

func (n *Node) Get(r ReadRequest) (ReadResult, error) {
	if r.OwnershipEpoch != 0 && r.OwnershipEpoch != n.epoch {
		return ReadResult{}, ErrOwnershipEpoch
	}
	if n.revoked() {
		return ReadResult{}, ErrOwnerRevoked
	}
	var result ReadResult
	var err error
	if n.writer == nil {
		if err = n.admitStandbyRead(r); err != nil {
			return result, err
		}
		// Reads run in parallel on the standby's pool, outside n.mu.
		err = n.link.read(func(db *zova.DB) error {
			state, err := readWriterState(db)
			if err != nil {
				return err
			}
			// Wait before naming tables: a table can arrive with the main
			// sequence the caller waits for. Stores count their own.
			if r.Table != "" && state.Sequence < r.MinSequence {
				result.AppliedSequence = state.Sequence
				return ErrNotApplied
			}
			s, err := n.replicaSchema(state.schema)
			if err != nil {
				return err
			}
			// A store added to the namespace arrives with the cut that
			// adds it, before any write to it.
			if st := r.member(); st.Role != "" && r.MinSequence > 0 && !slices.Contains(s.Stores, st) {
				return ErrNotApplied
			}
			result, err = readLocal(db, s, r, n.link.cfg.Limits)
			return err
		})
	} else {
		result, err = n.writer.Get(r)
	}
	if errors.Is(err, ErrWriterClosed) {
		return ReadResult{}, ErrNodeClosed
	}
	if err == nil && result.AppliedSequence < r.MinSequence {
		return ReadResult{AppliedSequence: result.AppliedSequence}, ErrNotApplied
	}
	return result, err
}

// Read watches local commits. Capture the signal before reading so an
// intervening commit can never leave a waiter asleep.
func (n *Node) Read(ctx context.Context, r ReadRequest) (ReadResult, error) {
	for {
		var changed, stop <-chan struct{}
		if n.writer != nil {
			changed, stop = n.writer.changes(), n.writer.stop
		} else {
			n.mu.Lock()
			changed, stop = n.link.changed.wait(), n.link.done
			n.mu.Unlock()
		}
		result, err := n.Get(r)
		if !errors.Is(err, ErrNotApplied) {
			return result, err
		}
		select {
		case <-changed:
		case <-stop:
			return ReadResult{}, ErrNodeClosed
		case <-ctx.Done():
			return result, errors.Join(ErrNotApplied, ctx.Err())
		}
	}
}

func (n *Node) Status() (NodeStatus, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	s, err := n.status, n.closeErr
	if !s.Closing {
		s, err = n.snapshotLocked()
	}
	s.Standbys = append([]StandbyProgress(nil), s.Standbys...)
	return s, err
}

// admitStandbyRead checks a standby read and its commit token under n.mu,
// which also serializes the standby handle.
func (n *Node) admitStandbyRead(r ReadRequest) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.status.Closing {
		return ErrNodeClosed
	}
	if r.Namespace != n.status.Namespace {
		return ErrUnknownNamespace
	}
	if err := n.link.cfg.ValidateRead(r); err != nil {
		return err
	}
	if r.CommitToken == "" {
		return nil
	}
	t, err := parseToken(r.CommitToken)
	if err != nil {
		return err
	}
	reached, err := n.link.standby.Wait(t, zova.StandbyApplied, 0)
	if err != nil {
		return tokenError(err)
	}
	if !reached {
		return ErrNotApplied
	}
	return nil
}

func (n *Node) snapshotLocked() (NodeStatus, error) {
	if n.writer == nil {
		var state WriterState
		var schema namespaceSchema
		err := n.link.read(func(db *zova.DB) (err error) {
			if state, err = readWriterState(db); err == nil {
				schema, err = n.replicaSchema(state.schema)
			}
			if err == nil {
				n.status.Stores, err = storeProgress(db, schema)
			}
			return err
		})
		n.status.SchemaVersion = schema.Version
		if err == nil {
			err = n.storageLocked()
		}
		n.status.RequestEpoch = state.Sequence / RequestWindow
		n.status.DatabaseID, n.status.LocalSequence = state.DatabaseID, state.Sequence
		n.status.Ready = !n.status.Closing && err == nil
		return n.status, err
	}
	w := n.writer
	w.mu.Lock()
	defer w.mu.Unlock()
	state, err := readWriterState(w.db)
	s := &n.status
	if n.link != nil && err == nil {
		var st zova.ReplicationStatus
		st, err = w.db.ReplicationStatus()
		s.RetainedBytes, s.CopyLagBytes, s.HistoryHead = st.RetainedBytes, st.CopyLagBytes, st.LastK
	}
	if err == nil {
		s.Stores, err = storeProgress(w.db, w.schema)
	}
	if err == nil {
		err = n.storageLocked()
	}
	s.RequestEpoch = state.Sequence / RequestWindow
	s.DatabaseID, s.LocalSequence = state.DatabaseID, state.Sequence
	s.Draining = w.draining
	s.SchemaVersion = w.schema.Version
	s.PendingOperations, s.PendingBytes = w.pendingCount, w.pendingBytes
	failed := w.failed
	for _, c := range w.storeWriters() {
		c.mu.Lock()
		s.PendingOperations += c.pendingCount
		s.PendingBytes += c.pendingBytes
		failed = errors.Join(failed, c.failed)
		c.mu.Unlock()
	}
	s.Ready = !s.Closing && failed == nil && err == nil
	if failed != nil {
		s.Blocked = failed.Error()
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
			n.writer.stopAdmission()
			<-n.writer.done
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
