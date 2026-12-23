package cluster

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	nats "github.com/nats-io/nats.go"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/transfer"
)

// Runtime hosts every namespace assigned to the local node, one Node and one
// database per namespace, with a separate persistent controller.
type Runtime struct {
	// manualTx leaves transaction recovery to the caller (tests only).
	manualTx      bool
	drainComplete bool
	writes        int
	drained       chan struct{} // non-nil once admission stops, closed after the last Write returns
	drains        map[string]*namespaceDrain
	inflight      map[string]int // admitted writes by namespace
	cluster       *cluster
	server        *embeddedServer // nil with an external broker
	rpc           forwardRPC
	routes        readRoutes
	dir           string
	options       NodeOptions
	reconcile     sync.Mutex // serialize opens and shutdown, never held by requests
	// droppedHistory names, by namespace, the retired history of this
	// former owner whose streams it deleted. Reconciliation serializes it.
	droppedHistory map[string]string
	mu             sync.RWMutex // protects hosted, nodes, failed, refused and write admission
	closed         bool
	stop           chan struct{}
	retries        sync.WaitGroup
	controller     *controller
	txMu           sync.Mutex // protects tx, txErr and txSub
	tx             *txSite
	txErr          error
	txSub          *nats.Subscription
	txChanged      engine.Broadcast // fires when the decision stream stores a record
	placed         engine.Broadcast // fires when the control stream stores a placement
	opened         engine.Broadcast // fires when a namespace's node is installed or fails to open
	closeOnce      sync.Once
	closeErr       error
	cfg            jlite.Config
	created        catalogue // namespaces beyond cfg's
	hosted         []string
	nodes          map[string]*Node
	failed         map[string]error
	// refused holds, for each namespace this node owns, since when Zova has
	// refused to open its set for good. It outlives the retries in between.
	refused   map[string]time.Time
	indexMu   sync.Mutex // protects indexRuns
	indexRuns map[string]*indexRun
	metrics   *metrics
}

// OpenRuntime reconciles file or JetStream assignments and reopens each hosted namespace. A namespace
// that fails to open is reported by Status and rejects requests; it does not
// prevent the others from starting and can be retried with RetryOpen.
func OpenRuntime(dir string, cfg jlite.Config, o NodeOptions) (*Runtime, error) {
	return openRuntime(context.Background(), dir, cfg, o, nil, false)
}

func openRuntime(ctx context.Context, dir string, cfg jlite.Config, o NodeOptions, embedded *ServerOptions, manualTx bool) (*Runtime, error) {
	start := time.Now()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.Normalized()
	if o.FailoverAfter < 0 || o.FailoverAfter > 0 && cfg.ClusterID == "" {
		return nil, fmt.Errorf("%w: failover needs a managed cluster and a positive delay", jlite.ErrInvalidConfig)
	}
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	var srv *embeddedServer
	if embedded != nil {
		if srv, err = newServer(serverDir(dir), cfg, *embedded); err != nil {
			return nil, err
		}
		// start picks the port.
		o.Broker = jlite.ConnectionOptions{URL: "nats://127.0.0.1", Username: srv.user, Password: srv.password, RequestTimeout: o.Broker.RequestTimeout}
	}
	if cfg.ClusterID != "" {
		if err := transfer.ValidateConnectionOptions(o.Broker); err != nil {
			return nil, err
		}
	}
	for _, a := range cfg.Namespaces {
		if a.Hosts(cfg.NodeID) && len(a.Replicas) != 0 {
			if o.Broker.URL == "" {
				return nil, fmt.Errorf("%s: %w", a.Namespace, jlite.ErrReplicationUnavailable)
			}
			if err := transfer.ValidateConnectionOptions(o.Broker); err != nil {
				return nil, err
			}
		}
	}
	c, err := openController(dir, cfg)
	if err != nil {
		return nil, fmt.Errorf("open controller: %w", err)
	}
	r := &Runtime{stop: make(chan struct{}), dir: dir, options: o, controller: c, cfg: cfg, nodes: map[string]*Node{}, failed: map[string]error{}, refused: map[string]time.Time{}, metrics: &metrics{}}
	r.options.writerMetrics = &r.metrics.writer
	r.server = srv
	defer func() { r.metrics.open.Store(int64(time.Since(start))) }()
	if r.forwarding() {
		if err = transfer.ValidateConnectionOptions(o.Broker); err != nil {
			return nil, errors.Join(err, c.close())
		}
		if srv != nil {
			if err = srv.start(ctx); err != nil {
				return nil, errors.Join(err, r.Close())
			}
			r.options.Broker.URL = srv.nats.ClientURL()
		}
		r.startRPC()
	}
	if cfg.ClusterID != "" {
		r.manualTx = manualTx
		r.cluster = &cluster{}
		if err = r.startManaged(ctx); err != nil {
			return nil, errors.Join(err, r.Close())
		}
		return r, nil
	}
	for _, a := range cfg.Namespaces {
		if !a.Hosts(cfg.NodeID) {
			continue
		}
		r.hosted = append(r.hosted, a.Namespace)
		if err := r.open(jlite.Placement{Assignment: a, OwnershipEpoch: jlite.OwnershipEpoch}); err != nil {
			return nil, errors.Join(err, r.Close())
		}
	}
	for _, a := range cfg.Namespaces {
		if len(a.Replicas) == 0 || !a.Hosts(cfg.NodeID) {
			continue
		}
		if _, err := r.node(a.Namespace); err == nil {
			continue
		}
		r.retries.Add(1)
		go r.retryReplication(a.Namespace)
	}
	return r, nil
}

// A standby may start before its owner has finished publishing the first
// bootstrap. Retry transport failures without resetting identity conflicts.
func (r *Runtime) retryReplication(name string) {
	defer r.retries.Done()
	for {
		_, err := r.node(name)
		if err == nil || errors.Is(err, jlite.ErrIdentityMismatch) || errors.Is(err, jlite.ErrStreamPolicy) || errors.Is(err, jlite.ErrUnsupportedVersion) {
			return
		}
		select {
		case <-r.stop:
			return
		case <-time.After(time.Second):
		}
		if err = r.RetryOpen(name); err == nil || errors.Is(err, jlite.ErrNodeClosed) {
			return
		}
	}
}

// open returns controller failures directly and isolates storage failures
// to the affected namespace. Publish the node only after recording the result.
func (r *Runtime) open(p jlite.Placement) error {
	a := p.Assignment
	initialized, err := r.controller.initialized(a)
	if err != nil {
		return err
	}
	path, failure := namespacePath(r.dir, a.Namespace, initialized && a.Owner == r.cfg.NodeID && p.Grant == nil)
	if failure == nil && p.Grant != nil && a.Owner == r.cfg.NodeID {
		path, failure = r.controller.promotedPath(p, path)
	}
	var n *Node
	if failure == nil && (p.Revision != 0 || len(a.Replicas) > 0) {
		n, failure = r.openReplicated(path, p)
	} else if failure == nil {
		n, failure = OpenNode(path, a.Namespace, r.cfg, r.options)
	}
	if failure == nil && n.writer != nil && p.Revision != 0 {
		hs, e := r.controller.txHolds(a.Namespace)
		if e == nil {
			e = n.checkPrepared(hs)
		}
		if e != nil {
			return errors.Join(e, n.Close())
		}
		if p.Grant != nil {
			// Each inherited transaction holds its members until it completes.
			for _, ref := range p.Prepared {
				w, e := n.writer.TxWriter(ref.Members)
				if e != nil {
					return errors.Join(e, n.Close())
				}
				w.SetHeld(true)
			}
		}
	}
	if err := r.controller.recordOpen(a.Namespace, failure); err != nil {
		if n != nil {
			return errors.Join(err, n.Close())
		}
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	defer r.opened.Fire()
	if a.Owner != r.cfg.NodeID || !setRefused(failure) {
		delete(r.refused, a.Namespace)
	} else if r.refused[a.Namespace].IsZero() {
		r.refused[a.Namespace] = time.Now()
	}
	if failure != nil {
		r.failed[a.Namespace] = failure
	} else {
		delete(r.failed, a.Namespace)
		if n.writer != nil && (r.drained != nil || r.drains[a.Namespace] != nil) {
			n.writer.Drain()
		}
		r.nodes[a.Namespace] = n
	}
	return nil
}

// setRefused reports whether an open failed because Zova cannot bring the
// database set to one consistent state. Opening it again does not help.
func setRefused(err error) bool {
	var refusal *zova.Error
	return errors.As(err, &refusal) && refusal.Status == zova.StatusCommitSetNeedsRepair
}

// RetryOpen retries a failed local open or reconciles the current managed revision.
func (r *Runtime) RetryOpen(namespace string) error {
	r.reconcile.Lock()
	defer r.reconcile.Unlock()
	if r.closed {
		return jlite.ErrNodeClosed
	}
	if r.cluster != nil {
		return r.syncNamespace(namespace)
	}
	if r.failed[namespace] == nil {
		_, err := r.node(namespace)
		return err
	}
	a, err := r.cfg.Assignment(namespace)
	if err != nil {
		return err
	}
	if err := r.open(jlite.Placement{Assignment: a, OwnershipEpoch: jlite.OwnershipEpoch}); err != nil {
		return err
	}
	_, err = r.node(namespace)
	return err
}

// Namespaces lists the hosted namespaces in configuration order, then those
// created at runtime by name.
func (r *Runtime) Namespaces() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return append([]string(nil), r.hosted...)
}

func (r *Runtime) node(namespace string) (*Node, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if n := r.nodes[namespace]; n != nil {
		return n, nil
	}
	if err := r.failed[namespace]; err != nil {
		return nil, fmt.Errorf("%w: %w", jlite.ErrNodeBlocked, err)
	}
	if deleted, _ := r.created.isDeleted(namespace); deleted {
		return nil, jlite.ErrNamespaceDeleted
	}
	if _, err := r.assignment(namespace); err != nil {
		return nil, err
	}
	return nil, jlite.ErrNotAssigned
}

// Write routes to the request's namespace; see Node.Write. A node that does
// not own the namespace forwards the request to the current owner when it has
// a broker connection.
func (r *Runtime) Write(ctx context.Context, request jlite.WriteRequest) (jlite.WriteResult, error) {
	return r.write(ctx, request, true)
}

func (r *Runtime) write(ctx context.Context, request jlite.WriteRequest, forward bool) (jlite.WriteResult, error) {
	if err := r.admitWrite(request.Namespace); err != nil {
		return jlite.WriteResult{}, err
	}
	defer r.finishWrite(request.Namespace)
	n, err := r.assignedNode(ctx, request.Namespace)
	if err == nil {
		start := time.Now()
		var result jlite.WriteResult
		if result, err = n.Write(ctx, request); !errors.Is(err, jlite.ErrNotOwner) {
			r.metrics.recordWrite(start, err)
			return result, err
		}
	}
	if !forward {
		return jlite.WriteResult{}, err
	}
	r.metrics.forwarded.Add(1)
	reply, err := r.forward(ctx, err, rpcCall{Write: &request})
	return reply.Write, err
}

// Get routes to the request's namespace; see Node.Get. A node that hosts no
// copy, or a standby under the owner read policy, forwards to the owner. With
// ReadFrom "any", a node without a copy may ask a standby instead.
func (r *Runtime) Get(request jlite.ReadRequest) (jlite.ReadResult, error) {
	return r.read(context.Background(), request, false, true)
}

// Read routes to the request's namespace and forwards like Get; see Node.Read.
func (r *Runtime) Read(ctx context.Context, request jlite.ReadRequest) (jlite.ReadResult, error) {
	return r.read(ctx, request, true, true)
}

func (r *Runtime) read(ctx context.Context, request jlite.ReadRequest, wait, forward bool) (jlite.ReadResult, error) {
	n, err := r.assignedNode(ctx, request.Namespace)
	if err == nil {
		var result jlite.ReadResult
		if wait {
			result, err = n.Read(ctx, request)
		} else {
			result, err = n.Get(request)
		}
		if !errors.Is(err, jlite.ErrNotOwner) {
			if forward {
				r.metrics.readLocal.Add(1)
			}
			return result, err
		}
	}
	if !forward {
		return jlite.ReadResult{}, err
	}
	reply, err := r.forward(ctx, err, rpcCall{Read: &request, Wait: wait})
	return reply.Read, err
}

// Status reports one hosted namespace. A namespace that failed to open is
// returned as blocked with its open error.
func (r *Runtime) Status(namespace string) (jlite.NodeStatus, error) {
	r.mu.RLock()
	failure := r.failed[namespace]
	r.mu.RUnlock()
	if failure != nil {
		return jlite.NodeStatus{NodeID: r.cfg.NodeID, Namespace: namespace, LastError: failure.Error(), Blocked: failure.Error()}, nil
	}
	n, err := r.node(namespace)
	if err != nil {
		return jlite.NodeStatus{}, err
	}
	return n.Status()
}

// Statuses reports every hosted namespace in configuration order. A status
// that cannot be sampled carries the sampling error in LastError.
func (r *Runtime) Statuses() []jlite.NodeStatus {
	hosted := r.Namespaces()
	statuses := make([]jlite.NodeStatus, 0, len(hosted))
	for _, namespace := range hosted {
		s, err := r.Status(namespace)
		if err != nil {
			s.NodeID, s.Namespace, s.Ready, s.LastError = r.cfg.NodeID, namespace, false, err.Error()
		}
		statuses = append(statuses, s)
	}
	return statuses
}

// Close shuts every namespace down concurrently and joins their errors.
func (r *Runtime) Close() error {
	r.closeOnce.Do(func() { r.closeErr = r.close() })
	return r.closeErr
}

func (r *Runtime) close() error {
	r.reconcile.Lock()
	r.closed = true
	close(r.stop)
	r.reconcile.Unlock()
	r.retries.Wait()
	if r.cluster != nil {
		r.cluster.mu.Lock()
		if r.cluster.nc != nil {
			r.cluster.nc.Close()
		}
		r.cluster.mu.Unlock()
	}
	var wg sync.WaitGroup
	errs := make([]error, len(r.hosted))
	for i, namespace := range r.hosted {
		if n := r.nodes[namespace]; n != nil {
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs[i] = n.Close()
			}()
		}
	}
	wg.Wait()
	if r.server != nil {
		// The controller's lock also guards the server's directory.
		r.server.stop()
	}
	return errors.Join(append(errs, r.controller.close())...)
}
