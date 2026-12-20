package jlite_test

import (
	"errors"
	"testing"

	"jlite"
	"jlite/internal/testkit"
)

func TestConsistencyInvalidRequirements(t *testing.T) {
	for _, p := range []jlite.NamespacePolicy{
		{Write: "published", RequiredStandbys: 1}, {Write: "local", TimeoutMS: 5},
		{Write: "replicated", RequiredStandbys: 2}, {Write: "applied", RequiredStandbys: -1},
		{Write: "applied", RequiredStandbys: 1, TimeoutMS: 60001}, {Write: "published", TimeoutMS: -1},
	} {
		cfg := testkit.Config()
		cfg.Namespaces[0].Policy = p
		if !errors.Is(cfg.Validate(), jlite.ErrInvalidConfig) {
			t.Fatalf("allowed %+v", p)
		}
	}
	for _, p := range []jlite.NamespacePolicy{{Read: "at_least"}, {Write: "published"}, {Write: "applied", RequiredStandbys: 1}} {
		cfg := testkit.LocalConfig()
		cfg.Namespaces[0].Policy = p
		if !errors.Is(cfg.Validate(), jlite.ErrInvalidConfig) {
			t.Fatalf("no history: %+v", p)
		}
	}
}
