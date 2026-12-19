package jlite

import (
	"fmt"
	"slices"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
)

// Zova's graph limits: names, kinds and edge types are ASCII letters,
// digits and _ . : - ; node ids are UTF-8.
const (
	maxGraphName = 128
	maxNodeID    = 512
	maxWalkDepth = 32
)

// GraphItem is one node of a graph read: the node itself, a neighbour
// reached through EdgeType, or a walk step at Depth reached from From.
type GraphItem struct {
	ID       string
	Kind     string
	EdgeType string `json:",omitempty"`
	Depth    uint32 `json:",omitempty"`
	From     string `json:",omitempty"`
}

func graphName(s string) bool {
	if len(s) == 0 || len(s) > maxGraphName {
		return false
	}
	for i := range len(s) {
		b := s[i]
		if !(b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || b == '_' || b == '.' || b == ':' || b == '-') {
			return false
		}
	}
	return true
}

func (m Mutation) validateGraph(l Limits) error {
	bad := func(why string) error { return fmt.Errorf("%w: %s", ErrInvalidRequest, why) }
	if m.Table != "" || len(m.Row) != 0 || len(m.Value) != 0 || m.objectFields() || m.vectorFields() || m.Store != "" && !validIdentifier(m.Store, 32) {
		return bad("a graph operation carries a store, graph, node keys, kind and edge type")
	}
	if !graphName(m.Graph) {
		return bad("graph names are 1 to 128 ASCII letters, digits or _ . : -")
	}
	node := m.Operation == GraphNodePut || m.Operation == GraphNodeDelete
	edge := m.Operation == GraphEdgePut || m.Operation == GraphEdgeDelete
	if !node && !edge {
		if m.Key != "" || m.Kind != "" || m.EdgeType != "" || m.To != "" {
			return bad("a graph operation on a whole graph names no node")
		}
		return nil
	}
	if err := validateName(m.Key, maxNodeID, l); err != nil {
		return err
	}
	if m.Operation == GraphNodePut != (m.Kind != "") || m.Kind != "" && !graphName(m.Kind) {
		return bad("graph_node_put, and only it, sets a kind")
	}
	if !edge {
		if m.EdgeType != "" || m.To != "" {
			return bad("a node operation names no edge")
		}
		return nil
	}
	if !graphName(m.EdgeType) {
		return bad("an edge has an edge type")
	}
	return validateName(m.To, maxNodeID, l)
}

// applyGraph applies one validated graph mutation.
func applyGraph(v *zova.GraphStoreView, m Mutation) error {
	var err error
	edge := zova.GraphEdgeInput{GraphName: m.Graph, FromNodeID: m.Key, EdgeType: m.EdgeType, ToNodeID: m.To}
	switch m.Operation {
	case GraphCreate:
		if err = v.CreateGraph(m.Graph); zovaStatus(err) == zova.StatusGraphExists {
			return nil
		}
	case GraphDelete:
		if err = v.DeleteGraph(m.Graph); zovaStatus(err) == zova.StatusGraphNotFound {
			return nil
		}
	case GraphNodePut:
		err = v.PutGraphNode(zova.GraphNodeInput{GraphName: m.Graph, NodeID: m.Key, Kind: m.Kind, TargetType: zova.GraphTargetNone})
	case GraphNodeDelete:
		switch err = v.DeleteGraphNode(m.Graph, m.Key); zovaStatus(err) {
		case zova.StatusGraphNotFound, zova.StatusGraphNodeNotFound:
			return nil
		}
	case GraphEdgePut:
		err = v.PutGraphEdge(edge)
	case GraphEdgeDelete:
		switch err = v.DeleteGraphEdge(edge); zovaStatus(err) {
		case zova.StatusGraphNotFound, zova.StatusGraphNodeNotFound, zova.StatusGraphEdgeNotFound:
			return nil
		}
	}
	return storeRejection(err)
}

func (a Assignment) validateGraphRead(r ReadRequest, l Limits) error {
	ok := (r.Store == "" || validIdentifier(r.Store, 32)) && slices.Contains(a.Stores, storeOf("graph", r.Store)) &&
		graphName(r.Graph) && validateName(r.Key, maxNodeID, l) == nil && r.Table == "" && len(r.PrimaryKey) == 0 &&
		len(r.Where) == 0 && len(r.After) == 0 && (r.EdgeType == "" || graphName(r.EdgeType)) && r.Depth <= maxWalkDepth &&
		(r.Direction == "" || r.Direction == "out" || r.Direction == "in")
	if r.Direction == "" && r.Depth == 0 {
		ok = ok && r.Limit == 0 && r.EdgeType == ""
	} else {
		ok = ok && r.Limit > 0 && r.Limit <= maxItems(l)
	}
	if !ok {
		return fmt.Errorf("%w: a graph read names a declared graph store, a graph and a node, and for neighbours or a walk a direction or depth and a bounded limit", ErrInvalidRequest)
	}
	return nil
}

// readGraph serves a graph read. The store's position is read first, so
// what follows is at least that recent.
func readGraph(db *zova.DB, r ReadRequest) (result ReadResult, err error) {
	st := storeOf("graph", r.Store)
	view, err := db.StoreView(zova.StoreRoleGraph, st.Name)
	if err != nil {
		return result, err
	}
	v, err := view.Graphs()
	if err != nil {
		return result, err
	}
	if result.AppliedSequence, err = memberSequence(db, st); err != nil {
		return result, err
	}
	missing := func(err error) bool {
		s := zovaStatus(err)
		return s == zova.StatusGraphNotFound || s == zova.StatusGraphNodeNotFound
	}
	node, err := v.GetGraphNode(r.Graph, r.Key)
	if missing(err) {
		return result, nil
	}
	if err != nil {
		return result, err
	}
	result.Found = true
	if r.Direction == "" && r.Depth == 0 {
		result.Nodes = []GraphItem{{ID: node.NodeID, Kind: node.Kind}}
		return result, nil
	}
	dir := zova.GraphNeighborOutgoing
	if r.Direction == "in" {
		dir = zova.GraphNeighborIncoming
	}
	var edgeType *string
	if r.EdgeType != "" {
		edgeType = &r.EdgeType
	}
	if r.Depth == 0 {
		next, err := v.GraphNeighbors(zova.GraphNeighborsOptions{GraphName: r.Graph, NodeID: r.Key, Direction: dir, EdgeType: edgeType, Limit: uint(r.Limit)})
		if err != nil {
			return result, err
		}
		result.Nodes = make([]GraphItem, len(next))
		for i, n := range next {
			result.Nodes[i] = GraphItem{ID: n.NodeID, Kind: n.Kind, EdgeType: n.EdgeType}
		}
		return result, nil
	}
	walk, err := v.GraphWalkDirection(zova.GraphWalkDirectionOptions{GraphName: r.Graph, StartNodeID: r.Key, Direction: dir, EdgeType: edgeType, MaxDepth: r.Depth, Limit: uint(r.Limit)})
	if err != nil {
		return result, err
	}
	result.Nodes = make([]GraphItem, len(walk))
	for i, n := range walk {
		item := GraphItem{ID: n.NodeID, Kind: n.Kind, Depth: n.Depth}
		if n.PredecessorNodeID != nil {
			item.From = *n.PredecessorNodeID
		}
		if n.EdgeType != nil {
			item.EdgeType = *n.EdgeType
		}
		result.Nodes[i] = item
	}
	return result, nil
}
