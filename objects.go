package jlite

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"slices"
	"strconv"
)

// maxChunkBytes is the largest object chunk Zova stores.
const maxChunkBytes = 64 << 10

// ChunkRef names one stored chunk by content address and size.
type ChunkRef struct {
	ID   string `json:"id"`
	Size uint64 `json:"size"`
}

// ObjectInfo describes a found object. A manifest read also lists its chunks.
type ObjectInfo struct {
	Size   uint64
	Chunks []ChunkRef `json:",omitempty"`
}

// ObjectID returns the content address of data: its lowercase hex SHA-256.
func ObjectID(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// ParseContentID parses an object's content ID: the lowercase hex SHA-256
// of its data.
func ParseContentID(s string) (id [32]byte, ok bool) {
	if len(s) != 64 {
		return id, false
	}
	for i := range len(s) {
		if b := s[i]; !(b >= '0' && b <= '9' || b >= 'a' && b <= 'f') {
			return id, false
		}
	}
	_, err := hex.Decode(id[:], []byte(s))
	return id, err == nil
}

func (m Mutation) validateObject(l Limits) error {
	bad := func(why string) error { return fmt.Errorf("%w: %s", ErrInvalidRequest, why) }
	if m.Table != "" || len(m.Row) != 0 || m.vectorFields() || m.graphFields() || m.Store != "" && !ValidIdentifier(m.Store, 32) {
		return bad("an object operation carries a store, key, value or chunks")
	}
	id, ok := ParseContentID(m.Key)
	if !ok {
		return bad("an object key is a lowercase hex SHA-256")
	}
	if m.Operation != ObjectAssemble && len(m.Chunks) != 0 {
		return bad("only object_assemble lists chunks")
	}
	switch m.Operation {
	case ObjectPut, ObjectChunk:
		limit := l.MaxValueBytes
		if m.Operation == ObjectChunk {
			limit = min(limit, maxChunkBytes)
			if len(m.Value) == 0 {
				return bad("a chunk is not empty")
			}
		}
		if len(m.Value) > limit {
			return bad("value exceeds byte limit")
		}
		if sha256.Sum256(m.Value) != id {
			return bad("key is not the SHA-256 of the value")
		}
	case ObjectAssemble:
		if len(m.Value) != 0 || len(m.Chunks) == 0 {
			return bad("object_assemble lists chunks and carries no value")
		}
		for _, c := range m.Chunks {
			if _, ok := ParseContentID(c.ID); !ok || c.Size == 0 || c.Size > maxChunkBytes {
				return bad("invalid chunk reference")
			}
		}
	case ObjectDelete, ObjectChunkDelete:
		if len(m.Value) != 0 {
			return bad("a delete carries no value")
		}
	}
	return nil
}

// ObjectRequests returns the writes that store data as one object of store
// and the object's id, as ObjectStream sends them.
func ObjectRequests(namespace, store, requestID string, data []byte, l Limits) (string, []WriteRequest, error) {
	var out []WriteRequest
	id, err := ObjectStream(namespace, store, requestID, bytes.NewReader(data), l, func(r WriteRequest) error {
		out = append(out, r)
		return nil
	})
	return id, out, err
}

// ObjectStream reads src to its end and passes send, in order, the writes
// that store what it read as one object of store; it returns the object's
// id. Content that fits one write is a single object_put. Longer content
// becomes chunk writes, sent as src is read, and then the write assembling
// them. Writes are named requestID-0, requestID-1, and so on. send delivers
// each to the store's owner with the store's request epoch, retrying it
// unchanged until it succeeds; an error from send stops the stream. Chunks
// sent before a stream stops stay stored until object_chunk_delete removes
// them.
func ObjectStream(namespace, store, requestID string, src io.Reader, l Limits, send func(WriteRequest) error) (string, error) {
	if err := l.validate(); err != nil {
		return "", err
	}
	name := func(i int) string { return requestID + "-" + strconv.Itoa(i) }
	if !ValidID(name(math.MaxInt32)) {
		return "", fmt.Errorf("%w: invalid request identity", ErrInvalidRequest)
	}
	fits := func(r WriteRequest) bool {
		r.RequestEpoch, r.OwnershipEpoch = math.MaxUint64, math.MaxUint64
		wire, err := json.Marshal(r)
		return err == nil && len(wire) <= l.MaxRequestBytes && r.Validate(l) == nil
	}
	write := func(i int, m Mutation) WriteRequest {
		m.Store = store
		return WriteRequest{RequestID: name(i), Namespace: namespace, Mutations: []Mutation{m}}
	}
	head := make([]byte, l.MaxValueBytes+1)
	n, err := io.ReadFull(src, head)
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return "", err
	}
	if n <= l.MaxValueBytes {
		id := ObjectID(head[:n])
		if put := write(0, Mutation{Operation: ObjectPut, Key: id, Value: head[:n]}); fits(put) {
			return id, send(put)
		}
	}
	size := min(l.MaxValueBytes, maxChunkBytes)
	src = io.MultiReader(bytes.NewReader(head[:n]), src)
	whole := sha256.New()
	var refs []ChunkRef
	var cur WriteRequest
	sent := 0
	for {
		chunk := make([]byte, size)
		n, err := io.ReadFull(src, chunk)
		if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
			return "", err
		}
		if n == 0 {
			break
		}
		chunk = chunk[:n]
		whole.Write(chunk)
		ref := ChunkRef{ID: ObjectID(chunk), Size: uint64(n)}
		// Validate bounds an assembly by its chunk count; stop before
		// sending a chunk that no assembly could use.
		if refs = append(refs, ref); 160+len(store)+96*len(refs) > l.MaxRequestBytes {
			return "", fmt.Errorf("%w: object has more chunks than one write assembles", ErrInvalidRequest)
		}
		m := Mutation{Operation: ObjectChunk, Key: ref.ID, Value: chunk, Store: store}
		next := cur
		next.Mutations = append(slices.Clip(cur.Mutations), m)
		if len(cur.Mutations) == 0 || !fits(next) {
			if len(cur.Mutations) != 0 {
				if err := send(cur); err != nil {
					return "", err
				}
				sent++
			}
			if next = write(sent, m); !fits(next) {
				return "", fmt.Errorf("%w: limits admit no chunk write", ErrInvalidRequest)
			}
		}
		cur = next
	}
	if err := send(cur); err != nil {
		return "", err
	}
	id := hex.EncodeToString(whole.Sum(nil))
	last := write(sent+1, Mutation{Operation: ObjectAssemble, Key: id, Chunks: refs})
	if !fits(last) {
		return "", fmt.Errorf("%w: object has more chunks than one write assembles", ErrInvalidRequest)
	}
	return id, send(last)
}
