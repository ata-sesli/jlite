package jlite_test

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"jlite"
	"jlite/internal/testkit"
)

func TestWriteRequestRejectsInvalidMutations(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*jlite.WriteRequest)
	}{
		{"empty request id", func(r *jlite.WriteRequest) { r.RequestID = "" }},
		{"unsafe request id", func(r *jlite.WriteRequest) { r.RequestID = "a.*" }},
		{"unknown operation", func(r *jlite.WriteRequest) { r.Mutations[0].Operation = "get" }},
		{"empty key", func(r *jlite.WriteRequest) { r.Mutations[0].Key = "" }},
		{"oversized key", func(r *jlite.WriteRequest) { r.Mutations[0].Key = strings.Repeat("k", 257) }},
		{"invalid utf8", func(r *jlite.WriteRequest) { r.Mutations[0].Key = string([]byte{255}) }},
		{"nul key", func(r *jlite.WriteRequest) { r.Mutations[0].Key = "a\x00b" }},
		{"oversized value", func(r *jlite.WriteRequest) { r.Mutations[0].Value = make([]byte, (64<<10)+1) }},
		{"delete with value", func(r *jlite.WriteRequest) { r.Mutations[0].Operation = jlite.Delete }},
		{"no mutations", func(r *jlite.WriteRequest) { r.Mutations = nil }},
		{"invalid later mutation", func(r *jlite.WriteRequest) { r.Mutations = append(r.Mutations, jlite.Mutation{Operation: jlite.Put}) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := testkit.Write()
			tc.edit(&r)
			if err := r.Validate(jlite.DefaultLimits()); !errors.Is(err, jlite.ErrInvalidRequest) {
				t.Fatalf("Validate = %v", err)
			}
		})
	}
	r := testkit.Write()
	r.Mutations[0].Key = strings.Repeat("k", 256)
	r.Mutations[0].Value = make([]byte, 64<<10)
	if err := r.Validate(jlite.DefaultLimits()); err != nil {
		t.Fatalf("boundary request: %v", err)
	}
}

func TestRetryReturnsStoredResultOrRejectsConflictingPayload(t *testing.T) {
	r := testkit.Write()
	fingerprint, err := r.Fingerprint(jlite.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	stored := jlite.StoredWrite{RequestID: r.RequestID, Fingerprint: fingerprint, Result: jlite.WriteResult{Namespace: r.Namespace, Sequence: 7}}
	got, err := jlite.RetryResult(r, stored, jlite.DefaultLimits())
	if err != nil || got != stored.Result {
		t.Fatalf("retry = %+v, %v", got, err)
	}
	for _, edit := range []func(*jlite.WriteRequest){
		func(r *jlite.WriteRequest) { r.Mutations[0].Key = "other" },
		func(r *jlite.WriteRequest) { r.Mutations[0].Value = []byte("different") },
		func(r *jlite.WriteRequest) { r.Mutations[0].Operation = jlite.Delete; r.Mutations[0].Value = nil },
		func(r *jlite.WriteRequest) { r.Namespace = "other" },
		func(r *jlite.WriteRequest) {
			r.Mutations = append(r.Mutations, jlite.Mutation{Operation: jlite.Delete, Key: "other"})
		},
		func(r *jlite.WriteRequest) {
			r.Mutations = []jlite.Mutation{{Operation: jlite.Delete, Key: "other"}, r.Mutations[0]}
		},
		func(r *jlite.WriteRequest) { r.RequestID = "req-2" },
	} {
		r := testkit.Write()
		edit(&r)
		if _, err := jlite.RetryResult(r, stored, jlite.DefaultLimits()); !errors.Is(err, jlite.ErrRequestConflict) {
			t.Fatalf("conflicting retry returned %v", err)
		}
	}
}

func TestFingerprintCanonicalizesEmptyValues(t *testing.T) {
	r := testkit.Write()
	r.Mutations[0].Value = nil
	a, err := r.Fingerprint(jlite.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	r.Mutations[0].Value = []byte{}
	r.RequestID = "another-request"
	b, err := r.Fingerprint(jlite.DefaultLimits())
	if err != nil || a != b {
		t.Fatalf("same logical payload fingerprint changed: %q, %q, %v", a, b, err)
	}
	// A digest must distinguish ambiguous concatenations of key/value fields.
	r.Mutations[0].Key, r.Mutations[0].Value = "ab", []byte("c")
	a, _ = r.Fingerprint(jlite.DefaultLimits())
	r.Mutations[0].Key, r.Mutations[0].Value = "a", []byte("bc")
	b, _ = r.Fingerprint(jlite.DefaultLimits())
	if bytes.Equal([]byte(a), []byte(b)) {
		t.Fatal("different structured payloads have the same fingerprint")
	}
}

func TestRetryRejectsUncommittedStoredPosition(t *testing.T) {
	r := testkit.Write()
	fingerprint, err := r.Fingerprint(jlite.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	stored := jlite.StoredWrite{RequestID: r.RequestID, Fingerprint: fingerprint, Result: jlite.WriteResult{Namespace: r.Namespace}}
	if _, err := jlite.RetryResult(r, stored, jlite.DefaultLimits()); !errors.Is(err, jlite.ErrInvalidRequest) {
		t.Fatalf("zero stored position accepted: %v", err)
	}
}
