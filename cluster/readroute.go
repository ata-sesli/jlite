package cluster

import (
	"context"
	"slices"
	"sync"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	nats "github.com/nats-io/nats.go"
	"jlite"
	"jlite/internal/engine"
)

// routeMemory is how long a standby's lag, or its failure to answer, counts.
// After it the standby is asked again, which measures it anew.
const routeMemory = 5 * time.Second

// readRoutes remembers what replies to forwarded requests told about the
// standbys of each namespace. It only chooses whom to ask: the node asked
// checks the ownership epoch and commit token itself.
type readRoutes struct {
	mu         sync.Mutex
	namespaces map[string]*namespaceRoutes
}

// namespaceRoutes holds positions of one history, in commits.
type namespaceRoutes struct {
	history string
	head    uint64 // the highest position seen
	picks   uint64
	nodes   map[string]*route
}

type route struct {
	applied uint64    // what the node applied, from its own replies or its owner's
	lag     uint64    // its distance from head when it last answered
	seen    time.Time // when it last answered, or failed to
	failed  bool
	running int    // requests in flight from this node
	picked  uint64 // orders the nodes by their last use
}

// of returns a namespace's routes. The caller holds t.mu.
func (t *readRoutes) of(namespace string) *namespaceRoutes {
	ns := t.namespaces[namespace]
	if ns == nil {
		if t.namespaces == nil {
			t.namespaces = map[string]*namespaceRoutes{}
		}
		ns = &namespaceRoutes{nodes: map[string]*route{}}
		t.namespaces[namespace] = ns
	}
	return ns
}

func (ns *namespaceRoutes) node(id string) *route {
	n := ns.nodes[id]
	if n == nil {
		n = &route{}
		ns.nodes[id] = n
	}
	return n
}

// pick chooses the standby to ask for a read, or "" for the owner. A read at
// a sequence goes to the owner, and one with a token only to a standby known
// to have applied it. Of the others, a standby with an unknown lag goes first,
// one request at a time, then the one with the least lag, the fewest requests
// in flight and the longest time unused. The caller releases the pick.
func (t *readRoutes) pick(p jlite.Placement, self string, r jlite.ReadRequest) string {
	if p.Policy.ReadFrom != "any" || r.MinSequence != 0 {
		return ""
	}
	var want zova.ReplicationPosition
	if r.CommitToken != "" {
		var err error
		if want, err = engine.DecodeToken(r.CommitToken); err != nil {
			return ""
		}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	ns := t.of(p.Namespace)
	if r.CommitToken != "" && want.HistoryID != ns.history {
		return ""
	}
	var best string
	var least []uint64
	for _, id := range p.Replicas {
		n := ns.node(id)
		fresh := time.Since(n.seen) < routeMemory
		if id == self || n.failed && fresh || n.applied < want.K {
			continue
		}
		rank := []uint64{1, n.lag, uint64(n.running), n.picked}
		if !fresh {
			rank[0], rank[1] = 0, 0
			if n.running > 0 {
				rank[0] = 2
			}
		}
		if best == "" || slices.Compare(rank, least) < 0 {
			best, least = id, rank
		}
	}
	if best != "" {
		n := ns.node(best)
		ns.picks++
		n.running++
		n.picked = ns.picks
	}
	return best
}

func (t *readRoutes) release(namespace, id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.of(namespace).node(id).running--
}

// avoid keeps reads away from a standby that could not serve one.
func (t *readRoutes) avoid(namespace, id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := t.of(namespace).node(id)
	n.failed, n.seen = true, time.Now()
}

// observe records the positions in a reply from a node.
func (t *readRoutes) observe(namespace, id string, reply rpcReply) {
	if reply.History == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	ns := t.of(namespace)
	if ns.history != reply.History {
		ns.history, ns.head = reply.History, 0
		for _, n := range ns.nodes {
			n.applied, n.lag, n.seen, n.failed = 0, 0, time.Time{}, false
		}
	}
	for node, k := range reply.Positions {
		n := ns.node(node)
		n.applied = max(n.applied, k)
		ns.head = max(ns.head, k)
	}
	n := ns.node(id)
	n.lag, n.seen, n.failed = lag(ns.head, reply.Positions[id]), time.Now(), false
}

// positions reports the history this node holds of a namespace and how far it
// got: what a standby applied, or what an owner published and each of its
// standbys reported as applied.
func (r *Runtime) positions(namespace string) (string, map[string]uint64) {
	n, err := r.node(namespace)
	if err != nil || n.link == nil {
		return "", nil
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.writer == nil {
		return n.status.HistoryID, map[string]uint64{r.cfg.NodeID: n.status.Applied}
	}
	at := map[string]uint64{r.cfg.NodeID: n.status.Published}
	for _, s := range n.status.Standbys {
		at[s.NodeID] = s.Applied
	}
	return n.status.HistoryID, at
}

// forwardRead asks a standby if the policy allows it and one is suitable, and
// otherwise, or if the standby can't serve the read, the owner. The standby
// gets half of the remaining time and doesn't wait for a token's commit,
// which the owner has.
func (r *Runtime) forwardRead(ctx context.Context, nc *nats.Conn, p jlite.Placement, call rpcCall) (rpcReply, error) {
	standby := r.routes.pick(p, r.cfg.NodeID, *call.Read)
	if standby == "" {
		r.metrics.readOwner.Add(1)
		return r.ask(ctx, nc, p.Owner, call)
	}
	deadline, _ := ctx.Deadline()
	half, cancel := context.WithTimeout(ctx, time.Until(deadline)/2)
	defer cancel()
	attempt := call
	attempt.Wait = false
	reply, err := r.ask(half, nc, standby, attempt)
	r.routes.release(p.Namespace, standby)
	if err == nil {
		r.metrics.readStandby.Add(1)
		return reply, nil
	}
	if ctx.Err() != nil {
		return rpcReply{}, err
	}
	if reply.History == "" {
		r.routes.avoid(p.Namespace, standby)
	}
	r.metrics.readFallbacks.Add(1)
	r.metrics.readOwner.Add(1)
	owned, err := r.ask(ctx, nc, p.Owner, call)
	if err == nil {
		// The request was fine, so the standby was at fault.
		r.routes.avoid(p.Namespace, standby)
	}
	return owned, err
}
