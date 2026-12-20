package engine

import (
	"fmt"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
)

// ReadMember names the store a read reads; the zero StoreSpec is main.
func ReadMember(r jlite.ReadRequest) jlite.StoreSpec {
	switch {
	case r.Object != "":
		return jlite.StoreOf("object", r.Store)
	case r.Collection != "":
		return jlite.StoreOf("vector", r.Store)
	case r.Graph != "":
		return jlite.StoreOf("graph", r.Store)
	}
	return jlite.StoreSpec{}
}

// storeRejection maps a store's refusal of a valid-looking mutation to a
// rejection of its request. Other errors are storage failures.
func storeRejection(err error) error {
	switch ZovaStatus(err) {
	case zova.StatusObjectManifestInvalid, zova.StatusObjectChunkNotFound,
		zova.StatusVectorCollectionNotFound, zova.StatusVectorDimensionMismatch, zova.StatusVectorInvalid,
		zova.StatusGraphNotFound, zova.StatusGraphNodeNotFound, zova.StatusGraphInvalid:
		return fmt.Errorf("%w: %v", jlite.ErrInvalidRequest, err)
	}
	return err
}

// MemberSequence reads a store's request ledger position.
func MemberSequence(db *zova.DB, st jlite.StoreSpec) (uint64, error) {
	v, found, err := SelectInt(db, "SELECT sequence FROM "+StoreSchema(st)+".jlite_progress WHERE singleton=1")
	if err == nil && (!found || v < 0) {
		err = jlite.ErrIdentityMismatch
	}
	return uint64(v), err
}

// ReadStoreProgress reads every store's request ledger position.
func ReadStoreProgress(db *zova.DB, s NamespaceSchema) ([]jlite.StoreProgress, error) {
	var out []jlite.StoreProgress
	for _, st := range s.Stores {
		seq, err := MemberSequence(db, st)
		if err != nil {
			return out, err
		}
		out = append(out, jlite.StoreProgress{Role: st.Role, Name: st.Name, Sequence: seq, RequestEpoch: seq / jlite.RequestWindow})
	}
	return out, nil
}
