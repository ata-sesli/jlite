package jlite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
)

// ErrOwnerUnreachable means a forwarded request was not delivered to the
// namespace owner, so it did not execute there.
var ErrOwnerUnreachable = errors.New("namespace owner is unreachable")

const (
	// forwardSlots bounds forwarded requests executing on one node.
	forwardSlots = 1024
	// maxForwardWait bounds how long an owner works on one forwarded request.
	maxForwardWait = 10 * time.Minute
)

func rpcSubject(node string) string { return fmt.Sprintf("jlite.v%d.rpc.%s", ProtocolVersion, node) }

// rpcCall carries exactly one client request to the namespace owner. The
// owner executes it locally and never forwards it again.
type rpcCall struct {
	Version   int           `json:"version"`
	TimeoutMS int64         `json:"timeout_ms"`
	Write     *WriteRequest `json:"write,omitempty"`
	Read      *ReadRequest  `json:"read,omitempty"`
	Wait      bool          `json:"wait,omitempty"`
	// Ping asks only whether the node is present.
	Ping bool `json:"ping,omitempty"`
}

type rpcReply struct {
	Write WriteResult `json:"write"`
	Read  ReadResult  `json:"read"`
	Codes []string    `json:"codes,omitempty"`
	Error string      `json:"error,omitempty"`
}

// wireErrors names the errors a forwarded request can return, so callers can
// still match them with errors.Is.
var wireErrors = []struct {
	code string
	err  error
}{
	{"invalid_request", ErrInvalidRequest}, {"request_conflict", ErrRequestConflict}, {"request_epoch", ErrRequestEpoch},
	{"row_exists", ErrRowExists}, {"row_not_found", ErrRowNotFound}, {"unknown_namespace", ErrUnknownNamespace},
	{"not_owner", ErrNotOwner}, {"not_assigned", ErrNotAssigned}, {"not_applied", ErrNotApplied},
	{"node_closed", ErrNodeClosed}, {"node_blocked", ErrNodeBlocked}, {"draining", ErrDraining},
	{"owner_fenced", ErrOwnerFenced}, {"ownership_epoch", ErrOwnershipEpoch}, {"placement_conflict", ErrPlacementConflict},
	{"obsolete_history", ErrObsoleteHistory}, {"token_unavailable", ErrTokenUnavailable},
	{"durability_timeout", ErrDurabilityTimeout}, {"publication_gap", ErrPublicationGap},
	{"sequence_exhausted", ErrSequenceExhausted}, {"writer_failed", ErrWriterFailed}, {"admission_full", ErrAdmissionFull},
	{"identity_mismatch", ErrIdentityMismatch}, {"unsupported_version", ErrUnsupportedVersion},
	{"owner_unreachable", ErrOwnerUnreachable}, {"owner_revoked", ErrOwnerRevoked}, {"unconfirmed", ErrUnconfirmed}, {"replication_unavailable", ErrReplicationUnavailable},
	{"deadline_exceeded", context.DeadlineExceeded}, {"canceled", context.Canceled},
}

// remoteError reproduces an owner's error: its text and the known errors it wrapped.
type remoteError struct {
	message string
	wraps   []error
}

func (e *remoteError) Error() string   { return e.message }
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
	return (errors.Is(err, ErrNotOwner) || errors.Is(err, ErrNotAssigned)) && !errors.Is(err, ErrNodeBlocked)
}

// currentOwner names the owner and ownership epoch a forwarded request
// must reach: the authoritative placement when managed, else the configuration.
func (r *Runtime) currentOwner(ctx context.Context, namespace string) (string, uint64, error) {
	if r.cluster == nil {
		a, err := r.cfg.assignment(namespace)
		return a.Owner, OwnershipEpoch, err
	}
	ctx, cancel := context.WithTimeout(ctx, r.options.Broker.RequestTimeout)
	defer cancel()
	p, err := r.Placement(ctx, namespace)
	if err != nil {
		return "", 0, err
	}
	if p.fenced() {
		return "", 0, ErrOwnerFenced
	}
	return p.Owner, p.OwnershipEpoch, nil
}

// forward sends a request refused locally with cause to the current owner. A
// request without an ownership epoch is bound to the owner's epoch, so an
// owner that lost the namespace in the meantime rejects it.
func (r *Runtime) forward(ctx context.Context, cause error, call rpcCall) (rpcReply, error) {
	nc := r.rpcConn()
	if !forwardable(cause) || nc == nil && !r.forwarding() {
		return rpcReply{}, cause
	}
	var namespace string
	var epoch *uint64
	if call.Write != nil {
		namespace, epoch = call.Write.Namespace, &call.Write.OwnershipEpoch
	} else {
		namespace, epoch = call.Read.Namespace, &call.Read.OwnershipEpoch
	}
	owner, current, err := r.currentOwner(ctx, namespace)
	if err != nil {
		return rpcReply{}, err
	}
	if owner == r.cfg.NodeID {
		return rpcReply{}, cause
	}
	if nc == nil {
		return rpcReply{}, fmt.Errorf("%w: %s: no broker connection", ErrOwnerUnreachable, owner)
	}
	if *epoch == 0 {
		*epoch = current
	}
	if _, ok := ctx.Deadline(); !ok {
		a, _ := r.cfg.assignment(namespace)
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.options.Broker.RequestTimeout+time.Duration(a.Policy.TimeoutMS)*time.Millisecond)
		defer cancel()
	}
	deadline, _ := ctx.Deadline()
	call.Version, call.TimeoutMS = ProtocolVersion, max(time.Until(deadline).Milliseconds(), 1)
	data, err := json.Marshal(call)
	if err != nil {
		return rpcReply{}, err
	}
	msg, err := nc.RequestWithContext(ctx, rpcSubject(owner), data)
	if errors.Is(err, nats.ErrNoResponders) || errors.Is(err, nats.ErrConnectionClosed) {
		return rpcReply{}, fmt.Errorf("%w: %s: %w", ErrOwnerUnreachable, owner, err)
	}
	if err != nil {
		// Delivery is unknown: retry with the same request identity.
		return rpcReply{}, fmt.Errorf("forward to %s: %w", owner, err)
	}
	var reply rpcReply
	if err = json.Unmarshal(msg.Data, &reply); err != nil {
		return rpcReply{}, fmt.Errorf("%w: forwarded reply: %w", ErrInvalidRequest, err)
	}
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
	nc, _, err := connectBroker(r.options.Broker, "_JLITE_REPLY."+r.cfg.NodeID+".rpc")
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
		_ = m.Respond(encodeReply(rpcReply{}, ErrAdmissionFull))
		return
	}
	r.rpc.serving.Add(1)
	r.rpc.mu.Unlock()
	go func() {
		defer func() {
			<-r.rpc.slots
			r.rpc.serving.Done()
		}()
		_ = m.Respond(r.serveRPC(m.Data))
	}()
}

func (r *Runtime) serveRPC(data []byte) []byte {
	var call rpcCall
	if err := json.Unmarshal(data, &call); err != nil {
		return encodeReply(rpcReply{}, fmt.Errorf("%w: forwarded request: %w", ErrInvalidRequest, err))
	}
	if call.Version != ProtocolVersion {
		return encodeReply(rpcReply{}, ErrUnsupportedVersion)
	}
	if call.Ping {
		return encodeReply(rpcReply{}, nil)
	}
	if call.TimeoutMS <= 0 || (call.Write == nil) == (call.Read == nil) {
		return encodeReply(rpcReply{}, fmt.Errorf("%w: forwarded request shape", ErrInvalidRequest))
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
	if call.Write != nil {
		reply.Write, err = r.write(ctx, *call.Write, false)
	} else {
		reply.Read, err = r.read(ctx, *call.Read, call.Wait, false)
	}
	return encodeReply(reply, err)
}
