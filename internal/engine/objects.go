package engine

import (
	"encoding/hex"
	"fmt"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
)

// applyObject applies one validated object mutation. Puts of content already
// stored and deletes of a missing object change nothing and succeed.
func applyObject(v *zova.ObjectStoreView, m jlite.Mutation) error {
	id, _ := jlite.ParseContentID(m.Key)
	var err error
	switch m.Operation {
	case jlite.ObjectPut:
		_, err = v.PutObject(m.Value)
	case jlite.ObjectChunk:
		err = v.PutObjectChunk(zova.ObjectChunkID(id), m.Value)
	case jlite.ObjectAssemble:
		chunks := make([]zova.ObjectChunk, len(m.Chunks))
		var offset uint64
		for i, c := range m.Chunks {
			hash, _ := jlite.ParseContentID(c.ID)
			chunks[i] = zova.ObjectChunk{Index: uint64(i), Hash: zova.ObjectChunkID(hash), Offset: offset, SizeBytes: c.Size}
			offset += c.Size
		}
		err = v.AssembleObjectFromChunks(zova.ObjectID(id), offset, chunks)
	case jlite.ObjectDelete:
		if err = v.DeleteObject(zova.ObjectID(id)); ZovaStatus(err) == zova.StatusObjectNotFound {
			return nil
		}
	case jlite.ObjectChunkDelete:
		_, err = v.DeleteObjectChunk(zova.ObjectChunkID(id))
	}
	if ZovaStatus(err) == zova.StatusObjectAlreadyExists {
		return nil
	}
	return storeRejection(err)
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
func readObject(db *zova.DB, r jlite.ReadRequest, l jlite.Limits) (result jlite.ReadResult, err error) {
	st := jlite.StoreOf("object", r.Store)
	raw, _ := jlite.ParseContentID(r.Object)
	id := zova.ObjectID(raw)
	v, err := objectView(db, st.Name)
	if err != nil {
		return result, err
	}
	if result.AppliedSequence, err = MemberSequence(db, st); err != nil {
		return result, err
	}
	size, err := v.ObjectSize(id)
	if ZovaStatus(err) == zova.StatusObjectNotFound {
		return result, nil
	}
	if err != nil {
		return result, err
	}
	info := &jlite.ObjectInfo{Size: size}
	if r.Manifest {
		m, err := v.ObjectManifest(id)
		if ZovaStatus(err) == zova.StatusObjectNotFound {
			return result, nil
		}
		if err != nil {
			return result, err
		}
		info.Size = m.SizeBytes
		for _, c := range m.Chunks {
			info.Chunks = append(info.Chunks, jlite.ChunkRef{ID: hex.EncodeToString(c.Hash[:]), Size: c.SizeBytes})
		}
		result.Found, result.Object = true, info
		return result, nil
	}
	if r.Offset > size {
		return result, fmt.Errorf("%w: offset beyond the object", jlite.ErrInvalidRequest)
	}
	length := uint64(l.MaxValueBytes)
	if r.Length != 0 {
		length = uint64(r.Length)
	}
	buf := make([]byte, min(length, size-r.Offset))
	if len(buf) != 0 {
		n, err := v.ReadObjectRange(id, r.Offset, buf)
		if ZovaStatus(err) == zova.StatusObjectNotFound {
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
