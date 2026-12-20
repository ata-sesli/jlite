package engine

import (
	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
)

// applyGraph applies one validated graph mutation.
func applyGraph(v *zova.GraphStoreView, m jlite.Mutation) error {
	var err error
	edge := zova.GraphEdgeInput{GraphName: m.Graph, FromNodeID: m.Key, EdgeType: m.EdgeType, ToNodeID: m.To}
	switch m.Operation {
	case jlite.GraphCreate:
		if err = v.CreateGraph(m.Graph); ZovaStatus(err) == zova.StatusGraphExists {
			return nil
		}
	case jlite.GraphDelete:
		if err = v.DeleteGraph(m.Graph); ZovaStatus(err) == zova.StatusGraphNotFound {
			return nil
		}
	case jlite.GraphNodePut:
		err = v.PutGraphNode(zova.GraphNodeInput{GraphName: m.Graph, NodeID: m.Key, Kind: m.Kind, TargetType: zova.GraphTargetNone})
	case jlite.GraphNodeDelete:
		switch err = v.DeleteGraphNode(m.Graph, m.Key); ZovaStatus(err) {
		case zova.StatusGraphNotFound, zova.StatusGraphNodeNotFound:
			return nil
		}
	case jlite.GraphEdgePut:
		err = v.PutGraphEdge(edge)
	case jlite.GraphEdgeDelete:
		switch err = v.DeleteGraphEdge(edge); ZovaStatus(err) {
		case zova.StatusGraphNotFound, zova.StatusGraphNodeNotFound, zova.StatusGraphEdgeNotFound:
			return nil
		}
	}
	return storeRejection(err)
}

// readGraph serves a graph read. The store's position is read first, so
// what follows is at least that recent.
func readGraph(db *zova.DB, r jlite.ReadRequest) (result jlite.ReadResult, err error) {
	st := jlite.StoreOf("graph", r.Store)
	view, err := db.StoreView(zova.StoreRoleGraph, st.Name)
	if err != nil {
		return result, err
	}
	v, err := view.Graphs()
	if err != nil {
		return result, err
	}
	if result.AppliedSequence, err = MemberSequence(db, st); err != nil {
		return result, err
	}
	missing := func(err error) bool {
		s := ZovaStatus(err)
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
		result.Nodes = []jlite.GraphItem{{ID: node.NodeID, Kind: node.Kind}}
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
		result.Nodes = make([]jlite.GraphItem, len(next))
		for i, n := range next {
			result.Nodes[i] = jlite.GraphItem{ID: n.NodeID, Kind: n.Kind, EdgeType: n.EdgeType}
		}
		return result, nil
	}
	walk, err := v.GraphWalkDirection(zova.GraphWalkDirectionOptions{GraphName: r.Graph, StartNodeID: r.Key, Direction: dir, EdgeType: edgeType, MaxDepth: r.Depth, Limit: uint(r.Limit)})
	if err != nil {
		return result, err
	}
	result.Nodes = make([]jlite.GraphItem, len(walk))
	for i, n := range walk {
		item := jlite.GraphItem{ID: n.NodeID, Kind: n.Kind, Depth: n.Depth}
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
