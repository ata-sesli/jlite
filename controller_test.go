package jlite_test

import (
	"errors"
	"testing"

	"jlite"
)

func TestNamespacePolicies(t *testing.T) {
	cfg, err := jlite.ParseConfig([]byte(`{"nodes":["a","b"],"namespaces":[
		{"namespace":"one","owner":"a","replicas":["b"],"policy":{"read":"owner"}},
		{"namespace":"two","owner":"a","replicas":["b"]}]}`), "b")
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.ValidateRead(jlite.ReadRequest{Namespace: "one", Key: "k"}); !errors.Is(err, jlite.ErrNotOwner) {
		t.Fatalf("standby served owner-only read: %v", err)
	}
	if err := cfg.ValidateRead(jlite.ReadRequest{Namespace: "two", Key: "k"}); err != nil {
		t.Fatal(err)
	}
	want := jlite.NamespacePolicy{Replication: "owner-standby", Read: "local", ReadFrom: "owner", Write: "local", Recovery: "none"}
	if got := cfg.Namespaces[1].Policy; got != want {
		t.Fatalf("defaults: %+v", got)
	}
	for _, p := range []jlite.NamespacePolicy{
		{Replication: "unknown"}, {Read: "unknown"}, {Write: "replicated"}, {Recovery: "unknown"},
	} {
		cfg.Namespaces[0].Policy = p
		if !errors.Is(cfg.Validate(), jlite.ErrInvalidConfig) {
			t.Fatalf("accepted unsupported policy %+v", p)
		}
	}
}
