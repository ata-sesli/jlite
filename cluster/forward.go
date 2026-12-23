package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	nats "github.com/nats-io/nats.go"
	"jlite"
	"jlite/internal/transfer"
)

const (
	// forwardSlots bounds forwarded requests executing on one node.
	forwardSlots = 1024
	// maxForwardWait bounds how long an owner works on one forwarded request.
	maxForwardWait = 10 * time.Minute
)

func rpcSubject(node string) string {
	return fmt.Sprintf("jlite.v%d.rpc.%s", jlite.ProtocolVersion, node)
}

// rpcCall carries exactly one client request, or part of a snapshot read, to
// the namespace owner, or a read to a standby. That node executes it locally
// and never forwards it again.
type rpcCall struct {
	Version   int                 `json:"version"`
	TimeoutMS int64               `json:"timeout_ms"`
	Write     *jlite.WriteRequest `json:"write,omitempty"`
	Read      *jlite.ReadRequest  `json:"read,omitempty"`
	Wait      bool                `json:"wait,omitempty"`
	Snapshot  *snapshotCall       `json:"snapshot,omitempty"`
	// Ping asks only whether the node is present, and with Namespace how
	// long it has been unable to commit to that namespace it owns.
	Ping      bool   `json:"ping,omitempty"`
	Namespace string `json:"namespace,omitempty"`
}

// target returns the call's namespace and the ownership epoch it is bound to.
func (c rpcCall) target() (string, *uint64) {
	switch {
	case c.Write != nil:
		return c.Write.Namespace, &c.Write.OwnershipEpoch
	case c.Read != nil:
		return c.Read.Namespace, &c.Read.OwnershipEpoch
	}
	return c.Snapshot.Namespace, &c.Snapshot.Epoch
}

type rpcReply struct {
	Write    jlite.WriteResult `json:"write"`
	Read     jlite.ReadResult  `json:"read"`
	Snapshot *snapshotReply    `json:"snapshot,omitempty"`
	Codes    []string          `json:"codes,omitempty"`
	Error    string            `json:"error,omitempty"`
	// StalledMS answers a ping that names a namespace.
	StalledMS int64 `json:"stalled_ms,omitempty"`
	// History and Positions tell how far the answering node, and on an
	// owner its standbys, got in the namespace's history; see positions.
	History   string            `json:"history,omitempty"`
	Positions map[string]uint64 `json:"positions,omitempty"`
}

// wireErrors names the errors a forwarded request can return, so callers can
// still match them with errors.Is.
var wireErrors = []struct {
	code string
	err  error
}{
	{"invalid_request", jlite.ErrInvalidRequest}, {"request_conflict", jlite.ErrRequestConflict}, {"request_epoch", jlite.ErrRequestEpoch},
	{"row_exists", jlite.ErrRowExists}, {"row_not_found", jlite.ErrRowNotFound}, {"unknown_namespace", jlite.ErrUnknownNamespace},
	{"namespace_deleted", jlite.ErrNamespaceDeleted},
	{"not_owner", jlite.ErrNotOwner}, {"not_assigned", jlite.ErrNotAssigned}, {"not_applied", jlite.ErrNotApplied},
	{"node_closed", jlite.ErrNodeClosed}, {"node_blocked", jlite.ErrNodeBlocked}, {"draining", jlite.ErrDraining},
	{"owner_fenced", jlite.ErrOwnerFenced}, {"ownership_epoch", jlite.ErrOwnershipEpoch}, {"placement_conflict", jlite.ErrPlacementConflict},
	{"obsolete_history", jlite.ErrObsoleteHistory}, {"token_unavailable", jlite.ErrTokenUnavailable},
	{"durability_timeout", jlite.ErrDurabilityTimeout}, {"publication_gap", jlite.ErrPublicationGap},
	{"sequence_exhausted", jlite.ErrSequenceExhausted}, {"writer_failed", jlite.ErrWriterFailed}, {"admission_full", jlite.ErrAdmissionFull},
	{"identity_mismatch", jlite.ErrIdentityMismatch}, {"unsupported_version", jlite.ErrUnsupportedVersion},
	{"owner_unreachable", jlite.ErrOwnerUnreachable}, {"owner_revoked", jlite.ErrOwnerRevoked}, {"unconfirmed", jlite.ErrUnconfirmed}, {"replication_unavailable", jlite.ErrReplicationUnavailable},
	{"deadline_exceeded", context.DeadlineExceeded}, {"canceled", context.Canceled},
}

// remoteError reproduces an owner's error: its text and the known errors it wrapped.
type remoteError struct {
	message string
	wraps   []error
}

func (e *remoteError) Error() string { return e.message }

func (e *remoteError) Unwrap() []error { return e.wraps }

func encodeReply(reply rpcReply, err error) []byte {
	if err != nil {
		reply.Error = err.Error()
		for _, w := range wireErrors {
			if errors.Is(err, w.err) {
				reply.Codes = append(reply.Codes, w.code)
			}
		}
	}
	data, _ := json.Marshal(reply)
	return data
}

func (reply rpcReply) err() error {
	if reply.Error == "" && len(reply.Codes) == 0 {
		return nil
	}
	e := &remoteError{message: reply.Error}
	for _, code := range reply.Codes {
		for _, w := range wireErrors {
			if w.code == code {
				e.wraps = append(e.wraps, w.err)
			}
		}
	}
	return e
}

// forwardable reports whether a local refusal means another node owns the
// namespace, rather than that the namespace or this node is unusable.
func forwardable(err error) bool {
	return (errors.Is(err, jlite.ErrNotOwner) || errors.Is(err, jlite.ErrNotAssigned)) && !errors.Is(err, jlite.ErrNodeBlocked)
}

// currentPlacement names the owner and ownership epoch a forwarded request
// must reach: the authoritative placement when managed, else the configuration.
func (r *Runtime) currentPlacement(ctx context.Context, namespace string) (jlite.Placement, error) {
	if r.cluster == nil {
		a, err := r.cfg.Assignment(namespace)
		return jlite.Placement{Assignment: a, OwnershipEpoch: jlite.OwnershipEpoch}, err
	}
	ctx, cancel := context.WithTimeout(ctx, r.options.Broker.RequestTimeout)
	defer cancel()
	p, err := r.Placement(ctx, namespace)
	if err == nil && fenced(p) {
		err = refusal(p)
	}
	return p, err
}

// forward sends a request refused locally with cause to the current owner, or
// a read to a standby if the policy allows it. A request without an ownership
// epoch is bound to the owner's epoch, so an owner that lost the namespace in
// the meantime rejects it.
func (r *Runtime) forward(ctx context.Context, cause error, call rpcCall) (rpcReply, error) {
	nc := r.rpcConn()
	if !forwardable(cause) || nc == nil && !r.forwarding() {
		return rpcReply{}, cause
	}
	namespace, epoch := call.target()
	var refused notHosted
	if !errors.As(cause, &refused) {
		var err error
		if refused.placement, err = r.currentPlacement(ctx, namespace); err != nil {
			return rpcReply{}, err
		}
	}
	p := refused.placement
	owner := p.Owner
	if owner == r.cfg.NodeID {
		return rpcReply{}, cause
	}
	if nc == nil {
		return rpcReply{}, fmt.Errorf("%w: %s: no broker connection", jlite.ErrOwnerUnreachable, owner)
	}
	if *epoch == 0 {
		*epoch = p.OwnershipEpoch
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.options.Broker.RequestTimeout+time.Duration(p.Policy.TimeoutMS)*time.Millisecond)
		defer cancel()
	}
	if call.Read != nil {
		return r.forwardRead(ctx, nc, p, call)
	}
	return r.ask(ctx, nc, owner, call)
}

// ask sends one request to a node and remembers the positions it reports. The
// context has a deadline.
func (r *Runtime) ask(ctx context.Context, nc *nats.Conn, node string, call rpcCall) (rpcReply, error) {
	deadline, _ := ctx.Deadline()
	call.Version, call.TimeoutMS = jlite.ProtocolVersion, max(time.Until(deadline).Milliseconds(), 1)
	data, err := json.Marshal(call)
	if err != nil {
		return rpcReply{}, err
	}
	msg, err := nc.RequestWithContext(ctx, rpcSubject(node), data)
	if errors.Is(err, nats.ErrNoResponders) || errors.Is(err, nats.ErrConnectionClosed) {
		return rpcReply{}, fmt.Errorf("%w: %s: %w", jlite.ErrOwnerUnreachable, node, err)
	}
	if err != nil {
		// Delivery is unknown: retry with the same request identity.
		return rpcReply{}, fmt.Errorf("forward to %s: %w", node, err)
	}
	var reply rpcReply
	if err = json.Unmarshal(msg.Data, &reply); err != nil {
		return rpcReply{}, fmt.Errorf("%w: forwarded reply: %w", jlite.ErrInvalidRequest, err)
	}
	namespace, _ := call.target()
	r.routes.observe(namespace, node, reply)
	return reply, reply.err()
}

// forwardRPC holds the node's request-forwarding connection. One connection
// both serves this node's subject and sends forwarded requests.
type forwardRPC struct {
	mu      sync.Mutex
	nc      *nats.Conn
	closed  bool
	slots   chan struct{}
	serving sync.WaitGroup
}

func (r *Runtime) forwarding() bool { return r.options.Broker.URL != "" }

func (r *Runtime) rpcConn() *nats.Conn {
	r.rpc.mu.Lock()
	defer r.rpc.mu.Unlock()
	if r.rpc.nc == nil || r.rpc.nc.IsClosed() {
		return nil
	}
	return r.rpc.nc
}

// startRPC connects once before returning, so a node that opens with its
// broker reachable serves forwarded requests at once, then keeps reconnecting.
func (r *Runtime) startRPC() {
	r.rpc.slots = make(chan struct{}, forwardSlots)
	closed := r.dialRPC()
	r.retries.Add(1)
	go func() {
		defer r.retries.Done()
		for {
			if closed != nil {
				select {
				case <-closed:
				case <-r.stop:
					r.closeRPC()
					return
				}
			}
			select {
			case <-r.stop:
				r.closeRPC()
				return
			case <-time.After(time.Second):
			}
			closed = r.dialRPC()
		}
	}()
}

func (r *Runtime) dialRPC() <-chan struct{} {
	nc, _, err := transfer.ConnectBroker(r.options.Broker, "_JLITE_REPLY."+r.cfg.NodeID+".rpc")
	if err != nil {
		return nil
	}
	closed := make(chan struct{})
	var once sync.Once
	nc.SetClosedHandler(func(*nats.Conn) { once.Do(func() { close(closed) }) })
	if _, err = nc.Subscribe(rpcSubject(r.cfg.NodeID), r.handleRPC); err == nil {
		err = nc.Flush()
	}
	r.rpc.mu.Lock()
	defer r.rpc.mu.Unlock()
	if err != nil || r.rpc.closed {
		nc.Close()
		return nil
	}
	if nc.IsClosed() {
		once.Do(func() { close(closed) })
	}
	r.rpc.nc = nc
	return closed
}

// closeRPC stops accepting forwarded requests and waits for those running.
func (r *Runtime) closeRPC() {
	r.rpc.mu.Lock()
	r.rpc.closed = true
	if r.rpc.nc != nil {
		r.rpc.nc.Close()
	}
	r.rpc.mu.Unlock()
	r.rpc.serving.Wait()
}

func (r *Runtime) handleRPC(m *nats.Msg) {
	r.rpc.mu.Lock()
	if r.rpc.closed {
		r.rpc.mu.Unlock()
		return
	}
	select {
	case r.rpc.slots <- struct{}{}:
	default:
		r.rpc.mu.Unlock()
		_ = m.Respond(encodeReply(rpcReply{}, jlite.ErrAdmissionFull))
		return
	}
	r.rpc.serving.Add(1)
	r.rpc.mu.Unlock()
	go func() {
		defer func() {
			<-r.rpc.slots
			r.rpc.serving.Done()
		}()
		if err := m.Respond(r.serveRPC(m.Data)); errors.Is(err, nats.ErrMaxPayload) {
			_ = m.Respond(encodeReply(rpcReply{}, fmt.Errorf("%w: the reply exceeds the broker's message size", jlite.ErrInvalidRequest)))
		}
	}()
}

func (r *Runtime) serveRPC(data []byte) []byte {
	var call rpcCall
	if err := json.Unmarshal(data, &call); err != nil {
		return encodeReply(rpcReply{}, fmt.Errorf("%w: forwarded request: %w", jlite.ErrInvalidRequest, err))
	}
	if call.Version != jlite.ProtocolVersion {
		return encodeReply(rpcReply{}, jlite.ErrUnsupportedVersion)
	}
	if call.Ping {
		return encodeReply(rpcReply{StalledMS: r.stalled(call.Namespace).Milliseconds()}, nil)
	}
	requests := 0
	for _, set := range []bool{call.Write != nil, call.Read != nil, call.Snapshot != nil} {
		if set {
			requests++
		}
	}
	if call.TimeoutMS <= 0 || requests != 1 {
		return encodeReply(rpcReply{}, fmt.Errorf("%w: forwarded request shape", jlite.ErrInvalidRequest))
	}
	ctx, cancel := context.WithTimeout(context.Background(), min(time.Duration(call.TimeoutMS)*time.Millisecond, maxForwardWait))
	defer cancel()
	go func() {
		select {
		case <-r.stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	var reply rpcReply
	var err error
	switch {
	case call.Write != nil:
		reply.Write, err = r.write(ctx, *call.Write, false)
	case call.Read != nil:
		reply.Read, err = r.read(ctx, *call.Read, call.Wait, false)
	default:
		var s snapshotReply
		s, err = r.snapshot(ctx, *call.Snapshot, false)
		reply.Snapshot = &s
	}
	namespace, _ := call.target()
	reply.History, reply.Positions = r.positions(namespace)
	return encodeReply(reply, err)
}
