package jlite

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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
)

// Mutation is one typed operation inside a write. Operation selects the type;
// keyed-record put and delete are the only types so far.
type Mutation struct {
	Operation Operation `json:"operation"`
	Key       string    `json:"key"`
	Value     []byte    `json:"value"`
}

func (m Mutation) validate(l Limits) error {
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
// all on the local owner. RequestID is scoped to Namespace and
// must be reused unchanged when retrying the same write.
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
	if !validID(r.RequestID) || !validID(r.Namespace) {
		return fmt.Errorf("%w: invalid request or namespace identity", ErrInvalidRequest)
	}
	if len(r.Mutations) == 0 {
		return fmt.Errorf("%w: a write needs at least one mutation", ErrInvalidRequest)
	}
	// Bound aggregate input before allocating an encoded request. Each
	// mutation contributes at least 32 bytes of JSON field names and syntax.
	left := l.MaxRequestBytes
	for _, m := range r.Mutations {
		if left < 32 || len(m.Key) > left-32 || len(m.Value) > left-32-len(m.Key) {
			return ErrInvalidRequest
		}
		left -= 32 + len(m.Key) + len(m.Value)
		if err := m.validate(l); err != nil {
			return err
		}
	}
	return nil
}

// normalized returns a copy that shares no memory with r, with nil and empty
// values made identical.
func (r WriteRequest) normalized() WriteRequest {
	mutations := make([]Mutation, len(r.Mutations))
	for i, m := range r.Mutations {
		m.Value = normalizedValue(m.Value)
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
	Namespace    string
	Sequence     uint64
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
	payload := struct {
		Namespace string     `json:"namespace"`
		Mutations []Mutation `json:"mutations"`
	}{r.Namespace, r.normalized().Mutations}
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
	if stored.Result.Sequence == 0 || stored.Result.Sequence > maxSequence {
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

// ReadRequest addresses a local keyed record. MinSequence, when nonzero, is the
// lowest applied position the read may be served from, typically a WriteResult's.
type ReadRequest struct {
	OwnershipEpoch uint64
	CommitToken    string
	Namespace      string
	Key            string
	MinSequence    uint64
}

// ReadResult is the record and contiguous applied position from one local read
// snapshot. Found distinguishes a missing record from an empty value.
type ReadResult struct {
	Value           []byte
	Found           bool
	AppliedSequence uint64
}

func validateKey(key string, l Limits) error {
	if len(key) == 0 || len(key) > l.MaxKeyBytes || !utf8.ValidString(key) || strings.ContainsRune(key, 0) {
		return fmt.Errorf("%w: key must be nonempty UTF-8 without NUL within the byte limit", ErrInvalidRequest)
	}
	return nil
}
