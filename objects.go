package jlite

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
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

func parseContentID(s string) (id [32]byte, ok bool) {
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

func (m Mutation) object() bool {
	switch m.Operation {
	case ObjectPut, ObjectChunk, ObjectAssemble, ObjectDelete:
		return true
	}
	return false
}

// member names the member m changes; the zero StoreSpec is main.
func (m Mutation) member() StoreSpec {
	if !m.object() {
		return StoreSpec{}
	}
	return objectStore(m.Store)
}

func objectStore(name string) StoreSpec {
	if name == "" {
		name = zova.DefaultStoreName
	}
	return StoreSpec{Role: "object", Name: name}
}

// store returns the store a write changes, unless it changes main.
func (r WriteRequest) store() (StoreSpec, bool) {
	if len(r.Mutations) == 0 {
		return StoreSpec{}, false
	}
	s := r.Mutations[0].member()
	return s, s.Role != ""
}

func (m Mutation) validateObject(l Limits) error {
	bad := func(why string) error { return fmt.Errorf("%w: %s", ErrInvalidRequest, why) }
	if m.Table != "" || len(m.Row) != 0 || m.Store != "" && !validIdentifier(m.Store, 32) {
		return bad("an object operation carries a store, key, value or chunks")
	}
	id, ok := parseContentID(m.Key)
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
			if _, ok := parseContentID(c.ID); !ok || c.Size == 0 || c.Size > maxChunkBytes {
				return bad("invalid chunk reference")
			}
		}
	case ObjectDelete:
		if len(m.Value) != 0 {
			return bad("object_delete carries no value")
		}
	}
	return nil
}

// applyObject applies one validated object mutation. Puts of content already
// stored and deletes of a missing object change nothing and succeed.
func applyObject(v *zova.ObjectStoreView, m Mutation) error {
	id, _ := parseContentID(m.Key)
	var err error
	switch m.Operation {
	case ObjectPut:
		_, err = v.PutObject(m.Value)
	case ObjectChunk:
		err = v.PutObjectChunk(zova.ObjectChunkID(id), m.Value)
	case ObjectAssemble:
		chunks := make([]zova.ObjectChunk, len(m.Chunks))
		var offset uint64
		for i, c := range m.Chunks {
			hash, _ := parseContentID(c.ID)
			chunks[i] = zova.ObjectChunk{Index: uint64(i), Hash: zova.ObjectChunkID(hash), Offset: offset, SizeBytes: c.Size}
			offset += c.Size
		}
		err = v.AssembleObjectFromChunks(zova.ObjectID(id), offset, chunks)
	case ObjectDelete:
		if err = v.DeleteObject(zova.ObjectID(id)); zovaStatus(err) == zova.StatusObjectNotFound {
			return nil
		}
	}
	switch zovaStatus(err) {
	case zova.StatusObjectAlreadyExists:
		return nil
	case zova.StatusObjectManifestInvalid, zova.StatusObjectChunkNotFound:
		return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	return err
}

// ObjectRequests returns the writes that store data as one object of store
// and the object's id. Data that fits one write is a single object_put;
// larger data becomes chunk writes followed by the write assembling them.
// Writes are named requestID-0, requestID-1, and so on. Send them in order
// to the store's owner, each with the store's request epoch, retrying each
// unchanged until it succeeds.
func ObjectRequests(namespace, store, requestID string, data []byte, l Limits) (string, []WriteRequest, error) {
	if err := l.validate(); err != nil {
		return "", nil, err
	}
	name := func(i int) string { return requestID + "-" + strconv.Itoa(i) }
	if !validID(name(len(data))) {
		return "", nil, fmt.Errorf("%w: invalid request identity", ErrInvalidRequest)
	}
	fits := func(r WriteRequest) bool {
		r.RequestEpoch, r.OwnershipEpoch = math.MaxUint64, math.MaxUint64
		wire, err := json.Marshal(r)
		return err == nil && len(wire) <= l.MaxRequestBytes && r.Validate(l) == nil
	}
	id := ObjectID(data)
	write := func(i int, m Mutation) WriteRequest {
		m.Store = store
		return WriteRequest{RequestID: name(i), Namespace: namespace, Mutations: []Mutation{m}}
	}
	if put := write(0, Mutation{Operation: ObjectPut, Key: id, Value: data}); fits(put) {
		return id, []WriteRequest{put}, nil
	}
	size := min(l.MaxValueBytes, maxChunkBytes)
	var out []WriteRequest
	var refs []ChunkRef
	var cur WriteRequest
	for off := 0; off < len(data); off += size {
		chunk := data[off:min(off+size, len(data))]
		ref := ChunkRef{ID: ObjectID(chunk), Size: uint64(len(chunk))}
		refs = append(refs, ref)
		m := Mutation{Operation: ObjectChunk, Key: ref.ID, Value: chunk, Store: store}
		next := cur
		next.Mutations = append(slices.Clip(cur.Mutations), m)
		if len(cur.Mutations) == 0 || !fits(next) {
			if len(cur.Mutations) != 0 {
				out = append(out, cur)
			}
			if next = write(len(out), m); !fits(next) {
				return "", nil, fmt.Errorf("%w: limits admit no chunk write", ErrInvalidRequest)
			}
		}
		cur = next
	}
	out = append(out, cur)
	last := write(len(out), Mutation{Operation: ObjectAssemble, Key: id, Chunks: refs})
	if !fits(last) {
		return "", nil, fmt.Errorf("%w: object has more chunks than one write assembles", ErrInvalidRequest)
	}
	return id, append(out, last), nil
}

// memberSequence reads a store's request ledger position.
func memberSequence(db *zova.DB, st StoreSpec) (sequence uint64, err error) {
	s, err := prepareSQL(db, "SELECT sequence FROM "+storeSchema(st)+".jlite_progress WHERE singleton=1")
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil {
		return 0, err
	}
	if step != zova.StepRow {
		return 0, ErrIdentityMismatch
	}
	v, err := s.ColumnInt64(0)
	if err == nil && v < 0 {
		err = ErrIdentityMismatch
	}
	return uint64(v), err
}

func objectView(db *zova.DB, name string) (*zova.ObjectStoreView, error) {
	view, err := db.StoreView(zova.StoreRoleObject, name)
	if err != nil {
		return nil, err
	}
	return view.Objects()
}

// readObject serves an object read. The store's position is read first, so
// the object read after it is at least that recent.
func readObject(db *zova.DB, r ReadRequest, l Limits) (result ReadResult, err error) {
	st := objectStore(r.Store)
	raw, _ := parseContentID(r.Object)
	id := zova.ObjectID(raw)
	v, err := objectView(db, st.Name)
	if err != nil {
		return result, err
	}
	if result.AppliedSequence, err = memberSequence(db, st); err != nil {
		return result, err
	}
	size, err := v.ObjectSize(id)
	if zovaStatus(err) == zova.StatusObjectNotFound {
		return result, nil
	}
	if err != nil {
		return result, err
	}
	info := &ObjectInfo{Size: size}
	if r.Manifest {
		m, err := v.ObjectManifest(id)
		if zovaStatus(err) == zova.StatusObjectNotFound {
			return result, nil
		}
		if err != nil {
			return result, err
		}
		info.Size = m.SizeBytes
		for _, c := range m.Chunks {
			info.Chunks = append(info.Chunks, ChunkRef{ID: hex.EncodeToString(c.Hash[:]), Size: c.SizeBytes})
		}
		result.Found, result.Object = true, info
		return result, nil
	}
	if r.Offset > size {
		return result, fmt.Errorf("%w: offset beyond the object", ErrInvalidRequest)
	}
	length := uint64(l.MaxValueBytes)
	if r.Length != 0 {
		length = uint64(r.Length)
	}
	buf := make([]byte, min(length, size-r.Offset))
	if len(buf) != 0 {
		n, err := v.ReadObjectRange(id, r.Offset, buf)
		if zovaStatus(err) == zova.StatusObjectNotFound {
			return result, nil
		}
		if err != nil {
			return result, err
		}
		buf = buf[:n]
	}
	result.Found, result.Object, result.Value = true, info, buf
	return result, nil
}

// storeProgress reads every store's request ledger position.
func storeProgress(db *zova.DB, s namespaceSchema) ([]StoreProgress, error) {
	var out []StoreProgress
	for _, st := range s.Stores {
		seq, err := memberSequence(db, st)
		if err != nil {
			return out, err
		}
		out = append(out, StoreProgress{Role: st.Role, Name: st.Name, Sequence: seq, RequestEpoch: seq / RequestWindow})
	}
	return out, nil
}

// StoreProgress reports a store's request ledger: the position of its last
// write and the request epoch its writes carry.
type StoreProgress struct {
	Role         string
	Name         string
	Sequence     uint64
	RequestEpoch uint64
}

// storeWriter returns the batching writer of a store, opened on first use on
// its own handle, after setup that needs the set's only handle. It declares
// only its store, so it commits concurrently with the main member's writer.
func (w *Writer) storeWriter(st StoreSpec) (*Writer, error) {
	if !slices.Contains(w.schema.Stores, st) {
		return nil, fmt.Errorf("%w: unknown %s store %q", ErrInvalidRequest, st.Role, st.Name)
	}
	w.storeMu.Lock()
	c := w.stores[st]
	w.storeMu.Unlock()
	if c != nil {
		return c, nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.available(); err != nil {
		return nil, err
	}
	w.storeMu.Lock()
	defer w.storeMu.Unlock()
	if c = w.stores[st]; c != nil {
		return c, nil
	}
	db, err := zova.Open(w.path)
	if err != nil {
		return nil, err
	}
	var objects *zova.ObjectStoreView
	if err = db.SetBusyTimeout(1000); err == nil {
		objects, err = objectView(db, st.Name)
	}
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	c = &Writer{managed: w.managed, db: db, path: w.path, cfg: w.cfg, schema: w.schema, namespace: w.namespace, options: w.options,
		parent: w, store: &st, objects: objects, draining: w.draining,
		scope: zova.PreparableScope{Writes: []zova.PreparedMember{zova.PreparedStore(storeRoles[st.Role], st.Name)}},
		queue: make(chan *queuedWrite, w.options.MaxPendingOperations), stop: make(chan struct{}), done: make(chan struct{})}
	if w.stores == nil {
		w.stores = make(map[StoreSpec]*Writer)
	}
	w.stores[st] = c
	go c.run()
	return c, nil
}

// storeWriters returns the store writers opened so far.
func (w *Writer) storeWriters() []*Writer {
	w.storeMu.Lock()
	defer w.storeMu.Unlock()
	out := make([]*Writer, 0, len(w.stores))
	for _, c := range w.stores {
		out = append(out, c)
	}
	return out
}

// setDraining closes admission on every member's writer. The caller holds w.mu.
func (w *Writer) setDraining() {
	w.draining = true
	for _, c := range w.storeWriters() {
		c.mu.Lock()
		c.draining = true
		c.mu.Unlock()
	}
}
