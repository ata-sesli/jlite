package jlite

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

// ErrInvalidRequest indicates an invalid operation, identity, key, or value.
var ErrInvalidRequest = errors.New("invalid request")

// ErrRequestConflict means a request identity was reused for different content.
var ErrRequestConflict = errors.New("request identity conflicts with stored write")

// Operation identifies a mutation's type. Reads are not replicated mutations.
type Operation string

const (
	Put    Operation = "put"
	Delete Operation = "delete"
	// Insert, Upsert and Update change one row of a declared table. Delete
	// with Table set deletes one row by primary key.
	Insert Operation = "insert"
	Upsert Operation = "upsert"
	Update Operation = "update"
	// Object operations change one object store, named by Store (empty is
	// the store named "default"). Key is the content address: the lowercase
	// hex SHA-256 of the object or chunk. object_put stores Value as a whole
	// object, object_chunk stores Value as one chunk of at most 64 KiB, and
	// object_assemble joins stored chunks, listed in order in Chunks, into
	// object Key. object_delete removes object Key; a missing object is not
	// an error. object_chunk_delete removes chunk Key unless an object uses
	// it; a missing or used chunk is not an error.
	ObjectPut         Operation = "object_put"
	ObjectChunk       Operation = "object_chunk"
	ObjectAssemble    Operation = "object_assemble"
	ObjectDelete      Operation = "object_delete"
	ObjectChunkDelete Operation = "object_chunk_delete"
	// Vector operations change one vector store, named by Store. A collection
	// is created with Dimensions and Metric (cosine, l2 or dot) and holds
	// float32 vectors. vector_put stores or replaces Vector as vector Key.
	// Creating a collection that exists with the same options, and deleting
	// a missing collection or vector, are not errors.
	VectorCollectionCreate Operation = "vector_collection_create"
	VectorCollectionDelete Operation = "vector_collection_delete"
	VectorPut              Operation = "vector_put"
	VectorDelete           Operation = "vector_delete"
	// Graph operations change one graph store, named by Store. A node is Key
	// with Kind; an edge runs from node Key to node To with EdgeType, and
	// both nodes must exist. Deleting a node deletes its edges. Creating an
	// existing graph, putting an existing edge, and deleting a missing graph,
	// node or edge are not errors.
	GraphCreate     Operation = "graph_create"
	GraphDelete     Operation = "graph_delete"
	GraphNodePut    Operation = "graph_node_put"
	GraphNodeDelete Operation = "graph_node_delete"
	GraphEdgePut    Operation = "graph_edge_put"
	GraphEdgeDelete Operation = "graph_edge_delete"
)

// Mutation is one typed operation inside a write. Without Table it changes a
// keyed record (put or delete). With Table it changes one row: Row holds JSON
// cells by column name, integers and reals as numbers, text as strings, blobs
// as base64 strings and NULL as null.
type Mutation struct {
	Operation Operation                  `json:"operation"`
	Key       string                     `json:"key"`
	Value     []byte                     `json:"value"`
	Table     string                     `json:"table,omitempty"`
	Row       map[string]json.RawMessage `json:"row,omitempty"`
	Store     string                     `json:"store,omitempty"`
	Chunks    []ChunkRef                 `json:"chunks,omitempty"`
	// Collection, Dimensions, Metric and Vector are vector fields.
	Collection string    `json:"collection,omitempty"`
	Dimensions uint32    `json:"dimensions,omitempty"`
	Metric     string    `json:"metric,omitempty"`
	Vector     []float32 `json:"vector,omitempty"`
	// Graph, Kind, EdgeType and To are graph fields.
	Graph    string `json:"graph,omitempty"`
	Kind     string `json:"kind,omitempty"`
	EdgeType string `json:"edge_type,omitempty"`
	To       string `json:"to,omitempty"`
}

func (m Mutation) validate(l Limits) error {
	switch m.member().Role {
	case "object":
		return m.validateObject(l)
	case "vector":
		return m.validateVector(l)
	case "graph":
		return m.validateGraph(l)
	}
	if m.Store != "" || m.objectFields() || m.vectorFields() || m.graphFields() {
		return fmt.Errorf("%w: only store operations name a store or store fields", ErrInvalidRequest)
	}
	if m.Table != "" {
		if m.Key != "" || len(m.Value) != 0 || len(m.Row) == 0 {
			return fmt.Errorf("%w: a row mutation carries only a table and cells", ErrInvalidRequest)
		}
		for _, raw := range m.Row {
			if !json.Valid(raw) {
				return fmt.Errorf("%w: invalid JSON cell", ErrInvalidRequest)
			}
		}
		switch m.Operation {
		case Insert, Upsert, Update, Delete:
			return nil
		}
		return fmt.Errorf("%w: unsupported row operation", ErrInvalidRequest)
	}
	if len(m.Row) != 0 {
		return fmt.Errorf("%w: cells need a table", ErrInvalidRequest)
	}
	if err := validateKey(m.Key, l); err != nil {
		return err
	}
	switch m.Operation {
	case Put:
		if len(m.Value) > l.MaxValueBytes {
			return fmt.Errorf("%w: value exceeds byte limit", ErrInvalidRequest)
		}
	case Delete:
		if len(m.Value) != 0 {
			return fmt.Errorf("%w: delete cannot carry a value", ErrInvalidRequest)
		}
	default:
		return fmt.Errorf("%w: unsupported operation", ErrInvalidRequest)
	}
	return nil
}

// WriteRequest is an ordered list of mutations that commit together or not at
// all on the local owner. All of them change one member: the main database
// (records and rows) or one store. RequestID is scoped to Namespace
// and that member, and must be reused unchanged when retrying the same write.
type WriteRequest struct {
	OwnershipEpoch uint64     `json:"ownership_epoch,omitempty"`
	RequestEpoch   uint64     `json:"request_epoch,omitempty"`
	RequestID      string     `json:"request_id"`
	Namespace      string     `json:"namespace"`
	Mutations      []Mutation `json:"mutations"`
}

// Validate checks request shape and configured record limits. The number of
// mutations is bounded by the encoded request size, not counted separately.
func (r WriteRequest) Validate(l Limits) error {
	if err := l.validate(); err != nil {
		return err
	}
	if !ValidID(r.RequestID) || !ValidID(r.Namespace) {
		return fmt.Errorf("%w: invalid request or namespace identity", ErrInvalidRequest)
	}
	if len(r.Mutations) == 0 {
		return fmt.Errorf("%w: a write needs at least one mutation", ErrInvalidRequest)
	}
	// Bound aggregate input before allocating an encoded request. Each
	// mutation contributes at least 32 bytes of JSON field names and syntax.
	left := l.MaxRequestBytes
	target := r.Mutations[0].member()
	for _, m := range r.Mutations {
		if m.member() != target {
			return fmt.Errorf("%w: a write changes one member", ErrInvalidRequest)
		}
		size := 32 + len(m.Key) + len(m.Value) + len(m.Table) + len(m.Store) + 96*len(m.Chunks) +
			len(m.Collection) + len(m.Metric) + 16*len(m.Vector) + len(m.Graph) + len(m.Kind) + len(m.EdgeType) + len(m.To)
		for name, raw := range m.Row {
			size += 6 + len(name) + len(raw)
		}
		if size > left {
			return ErrInvalidRequest
		}
		left -= size
		if err := m.validate(l); err != nil {
			return err
		}
	}
	return nil
}

// Normalized returns a copy that shares no memory with r, with nil and empty
// values made identical.
func (r WriteRequest) Normalized() WriteRequest {
	mutations := make([]Mutation, len(r.Mutations))
	for i, m := range r.Mutations {
		m.Value = normalizedValue(m.Value)
		if m.Row != nil {
			row := make(map[string]json.RawMessage, len(m.Row))
			for name, raw := range m.Row {
				row[name] = bytes.Clone(raw)
			}
			m.Row = row
		}
		m.Chunks = slices.Clone(m.Chunks)
		m.Vector = slices.Clone(m.Vector)
		mutations[i] = m
	}
	r.Mutations = mutations
	return r
}

// A nonzero Sequence confirms local commit even if a later durability wait
// fails. CommitToken is a URL-safe, unpadded base64 native Zova token.
type WriteResult struct {
	CommitToken  string `json:",omitempty"`
	Acknowledged string
	// Confirmed reports a managed owner's authoritative confirmation of the
	// local commit. Acknowledged reports the policy's durability level.
	Confirmed bool `json:",omitempty"`
	Namespace string
	Sequence  uint64
}

// StoredWrite is the durable retry metadata committed with a write's data.
// Writer persists this metadata atomically with the records.
type StoredWrite struct {
	RequestEpoch uint64
	RequestID    string
	Fingerprint  string
	Result       WriteResult
}

// Fingerprint hashes a canonical structured payload, excluding RequestID.
// Mutation order is part of it. Nil and empty put values are the same record;
// neither is a deletion.
func (r WriteRequest) Fingerprint(l Limits) (string, error) {
	if err := r.Validate(l); err != nil {
		return "", err
	}
	// A shallow copy suffices: encoding only reads the mutations.
	mutations := slices.Clone(r.Mutations)
	for i := range mutations {
		if len(mutations[i].Value) == 0 {
			mutations[i].Value = []byte{}
		}
	}
	payload := struct {
		Namespace string     `json:"namespace"`
		Mutations []Mutation `json:"mutations"`
	}{r.Namespace, mutations}
	wire, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(wire)
	return hex.EncodeToString(digest[:]), nil
}

// RetryResult returns the prior locally applied result for an identical retry.
// Callers load StoredWrite by namespace, request epoch and request ID.
func RetryResult(r WriteRequest, stored StoredWrite, l Limits) (WriteResult, error) {
	fingerprint, err := r.Fingerprint(l)
	if err != nil {
		return WriteResult{}, err
	}
	if stored.Result.Sequence == 0 || stored.Result.Sequence > MaxSequence {
		return WriteResult{}, fmt.Errorf("%w: invalid stored result position", ErrInvalidRequest)
	}
	if r.RequestEpoch != stored.RequestEpoch || r.RequestID != stored.RequestID || r.Namespace != stored.Result.Namespace || fingerprint != stored.Fingerprint {
		return WriteResult{}, ErrRequestConflict
	}
	return stored.Result, nil
}

func normalizedValue(value []byte) []byte {
	if len(value) == 0 {
		return []byte{}
	}
	return bytes.Clone(value)
}

// ReadRequest addresses one of:
//   - a keyed record (Key);
//   - one row of Table by its complete PrimaryKey, or with Limit a query: the
//     rows of Table that match every Where cell and every Range, ordered by
//     OrderBy then the primary key (only the primary key when OrderBy is
//     empty), descending with Descending, starting after the cursor After;
//   - with Object, one object of the object store Store: Length bytes from
//     Offset (zero: as many as MaxValueBytes allows), or with Manifest its
//     chunks;
//   - with Collection, vector Key of the vector store Store, or with Vector
//     the Limit nearest vectors;
//   - with Graph, node Key of the graph store Store, or with Direction (out
//     or in) its neighbours, or with Depth a walk from it, at most Limit
//     nodes, through edges of EdgeType when set.
//
// MinSequence, when nonzero, is the lowest applied position of the member
// read (main or the store) the read may be served from, typically a
// WriteResult's.
type ReadRequest struct {
	OwnershipEpoch uint64
	CommitToken    string
	Namespace      string
	Key            string
	Table          string
	PrimaryKey     map[string]json.RawMessage
	Where          map[string]json.RawMessage `json:",omitempty"`
	Range          map[string]Range           `json:",omitempty"`
	OrderBy        string                     `json:",omitempty"`
	Descending     bool                       `json:",omitempty"`
	After          map[string]json.RawMessage `json:",omitempty"`
	Limit          int                        `json:",omitempty"`
	Store          string                     `json:",omitempty"`
	Object         string                     `json:",omitempty"`
	Offset         uint64                     `json:",omitempty"`
	Length         int                        `json:",omitempty"`
	Manifest       bool                       `json:",omitempty"`
	Collection     string                     `json:",omitempty"`
	Vector         []float32                  `json:",omitempty"`
	Graph          string                     `json:",omitempty"`
	Direction      string                     `json:",omitempty"`
	Depth          uint32                     `json:",omitempty"`
	EdgeType       string                     `json:",omitempty"`
	MinSequence    uint64
}

// Range bounds one column of a table query: From is the lowest value
// included and To the first value excluded. Either may be omitted, but not
// both, and neither may be null. A row whose cell is null is outside every
// range. A range on a column without an index scans the table.
//
// A query's After cursor is the last row of the previous page: its complete
// primary key, plus the OrderBy column when that is not a key column. Null
// cells of OrderBy sort first in ascending order and last in descending
// order.
type Range struct {
	From json.RawMessage `json:"from,omitempty"`
	To   json.RawMessage `json:"to,omitempty"`
}

// isNull reports whether raw is the JSON null.
func isNull(raw json.RawMessage) bool {
	return string(bytes.TrimSpace(raw)) == "null"
}

// isQuery reports whether r uses a table query field.
func (r ReadRequest) isQuery() bool {
	return len(r.Where) != 0 || len(r.After) != 0 || len(r.Range) != 0 || r.OrderBy != "" || r.Descending
}

// ReadResult is what one local read snapshot holds and the contiguous applied
// position of the member read. Found distinguishes a missing record, row,
// object, vector or node from an empty one; a query or search that matched
// nothing is found but empty. More reports rows left beyond a query's page.
type ReadResult struct {
	Value           []byte
	Row             map[string]json.RawMessage
	Rows            []map[string]json.RawMessage `json:",omitempty"`
	More            bool                         `json:",omitempty"`
	Object          *ObjectInfo                  `json:",omitempty"`
	Collection      *CollectionInfo              `json:",omitempty"`
	Vector          []float32                    `json:",omitempty"`
	Matches         []VectorMatch                `json:",omitempty"`
	Nodes           []GraphItem                  `json:",omitempty"`
	Found           bool
	AppliedSequence uint64
}

func validateKey(key string, l Limits) error {
	if len(key) == 0 || len(key) > l.MaxKeyBytes || !utf8.ValidString(key) || strings.ContainsRune(key, 0) {
		return fmt.Errorf("%w: key must be nonempty UTF-8 without NUL within the byte limit", ErrInvalidRequest)
	}
	return nil
}

// MaxQueryRows bounds the rows of one query page.
const MaxQueryRows = 1000
