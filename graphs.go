package jlite

import (
	"fmt"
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
	if m.Table != "" || len(m.Row) != 0 || len(m.Value) != 0 || m.objectFields() || m.vectorFields() || m.Store != "" && !ValidIdentifier(m.Store, 32) {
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

func validateGraphRead(r ReadRequest, l Limits) error {
	ok := (r.Store == "" || ValidIdentifier(r.Store, 32)) &&
		graphName(r.Graph) && validateName(r.Key, maxNodeID, l) == nil && r.Table == "" && len(r.PrimaryKey) == 0 &&
		len(r.Where) == 0 && len(r.After) == 0 && (r.EdgeType == "" || graphName(r.EdgeType)) && r.Depth <= maxWalkDepth &&
		(r.Direction == "" || r.Direction == "out" || r.Direction == "in")
	if r.Direction == "" && r.Depth == 0 {
		ok = ok && r.Limit == 0 && r.EdgeType == ""
	} else {
		ok = ok && r.Limit > 0 && r.Limit <= l.MaxItems()
	}
	if !ok {
		return fmt.Errorf("%w: a graph read names a declared graph store, a graph and a node, and for neighbours or a walk a direction or depth and a bounded limit", ErrInvalidRequest)
	}
	return nil
}
