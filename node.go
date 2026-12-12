package jlite

import (
	"context"
	"errors"
	"sync"
)

var (
	ErrNodeClosed  = errors.New("node is closed")
	ErrNodeBlocked = errors.New("namespace is blocked")
	ErrNotApplied  = errors.New("local state has not reached the requested sequence")
)

type NodeOptions struct {
	Writer WriterOptions
}

func DefaultNodeOptions() NodeOptions {
	return NodeOptions{Writer: DefaultWriterOptions()}
}

// Ready describes the local database only.
type NodeStatus struct {
	NodeID            string
	Namespace         string
	Role              string
	DatabaseID        string
	LocalSequence     uint64
	PendingOperations int
	PendingBytes      int
	Ready             bool
	Closing           bool
	LastError         string
	Blocked           string
}

// Node hosts a local namespace. Native standby support is not available yet.
type Node struct {
	mu        sync.Mutex
	writer    *Writer
	status    NodeStatus
	closeOnce sync.Once
	closeErr  error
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
	return &Node{writer: w, status: NodeStatus{NodeID: cfg.NodeID, Namespace: namespace, Role: "owner"}}, nil
}

func (n *Node) Write(ctx context.Context, r WriteRequest) (WriteResult, error) {
	result, err := n.writer.Write(ctx, r)
	if errors.Is(err, ErrWriterClosed) {
		return WriteResult{}, ErrNodeClosed
	}
	return result, err
}

func (n *Node) Get(r ReadRequest) (ReadResult, error) {
	result, err := n.writer.Get(r)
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
		n.writer.mu.Lock()
		changed := n.writer.changed
		n.writer.mu.Unlock()
		result, err := n.Get(r)
		if !errors.Is(err, ErrNotApplied) {
			return result, err
		}
		select {
		case <-changed:
		case <-n.writer.stop:
			return ReadResult{}, ErrNodeClosed
		case <-ctx.Done():
			return result, errors.Join(ErrNotApplied, ctx.Err())
		}
	}
}

func (n *Node) Status() (NodeStatus, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.status.Closing {
		return n.status, n.closeErr
	}
	return n.snapshotLocked()
}

func (n *Node) snapshotLocked() (NodeStatus, error) {
	w := n.writer
	w.mu.Lock()
	defer w.mu.Unlock()
	state, err := readWriterState(w.db)
	s := &n.status
	s.DatabaseID, s.LocalSequence = state.DatabaseID, state.Sequence
	s.PendingOperations, s.PendingBytes = w.pendingCount, w.pendingBytes
	s.Ready = !s.Closing && w.failed == nil && err == nil
	if w.failed != nil {
		s.Blocked = w.failed.Error()
	}
	return *s, err
}

// Close stops admission and drains accepted writes before taking final status.
func (n *Node) Close() error {
	n.closeOnce.Do(func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		n.status.Closing = true
		n.writer.stopAdmission()
		<-n.writer.done
		_, err := n.snapshotLocked()
		n.closeErr = errors.Join(err, n.writer.Close())
	})
	return n.closeErr
}
