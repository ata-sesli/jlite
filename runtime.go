package jlite

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
)

// Runtime hosts every namespace assigned to the local node, one Node and one
// database file per namespace. Namespaces share nothing but the process.
type Runtime struct {
	cfg    Config
	hosted []string
	nodes  map[string]*Node
	failed map[string]error
}

// OpenRuntime opens dir/<namespace>.zova for each hosted namespace. A namespace
// that fails to open is reported by Status and rejects requests; it does not
// prevent the others from starting and is not retried until the next open.
func OpenRuntime(dir string, cfg Config, o NodeOptions) (*Runtime, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	r := &Runtime{cfg: cfg, nodes: map[string]*Node{}, failed: map[string]error{}}
	for _, a := range cfg.Namespaces {
		if !a.hosts(cfg.NodeID) {
			continue
		}
		r.hosted = append(r.hosted, a.Namespace)
		n, err := OpenNode(filepath.Join(dir, a.Namespace+".zova"), a.Namespace, cfg, o)
		if err != nil {
			r.failed[a.Namespace] = err
			continue
		}
		r.nodes[a.Namespace] = n
	}
	return r, nil
}

// Namespaces lists the hosted namespaces in configuration order.
func (r *Runtime) Namespaces() []string {
	return append([]string(nil), r.hosted...)
}

func (r *Runtime) node(namespace string) (*Node, error) {
	if n := r.nodes[namespace]; n != nil {
		return n, nil
	}
	if err := r.failed[namespace]; err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNodeBlocked, err)
	}
	if _, err := r.cfg.assignment(namespace); err != nil {
		return nil, err
	}
	return nil, ErrNotAssigned
}

// Write routes to the request's namespace; see Node.Write.
func (r *Runtime) Write(ctx context.Context, request WriteRequest) (WriteResult, error) {
	n, err := r.node(request.Namespace)
	if err != nil {
		return WriteResult{}, err
	}
	return n.Write(ctx, request)
}

// Get routes to the request's namespace; see Node.Get.
func (r *Runtime) Get(request ReadRequest) (ReadResult, error) {
	n, err := r.node(request.Namespace)
	if err != nil {
		return ReadResult{}, err
	}
	return n.Get(request)
}

// Read routes to the request's namespace; see Node.Read.
func (r *Runtime) Read(ctx context.Context, request ReadRequest) (ReadResult, error) {
	n, err := r.node(request.Namespace)
	if err != nil {
		return ReadResult{}, err
	}
	return n.Read(ctx, request)
}

// Status reports one hosted namespace. A namespace that failed to open is
// returned as blocked with its open error.
func (r *Runtime) Status(namespace string) (NodeStatus, error) {
	n, err := r.node(namespace)
	if failure := r.failed[namespace]; failure != nil {
		return NodeStatus{NodeID: r.cfg.NodeID, Namespace: namespace, LastError: failure.Error(), Blocked: failure.Error()}, nil
	}
	if err != nil {
		return NodeStatus{}, err
	}
	return n.Status()
}

// Statuses reports every hosted namespace in configuration order. A status
// that cannot be sampled carries the sampling error in LastError.
func (r *Runtime) Statuses() []NodeStatus {
	statuses := make([]NodeStatus, 0, len(r.hosted))
	for _, namespace := range r.hosted {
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
	return errors.Join(errs...)
}
