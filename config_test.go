package jlite_test

import (
	"errors"
	"testing"

	"jlite"
	"jlite/internal/testkit"
)

func TestConfigRejectsConflictingAssignments(t *testing.T) {
	if err := testkit.Config().Validate(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		edit func(*jlite.Config)
	}{
		{"unknown local node", func(c *jlite.Config) { c.NodeID = "missing" }},
		{"duplicate node", func(c *jlite.Config) { c.Nodes = append(c.Nodes, "owner") }},
		{"unknown owner", func(c *jlite.Config) { c.Namespaces[0].Owner = "missing" }},
		{"unknown replica", func(c *jlite.Config) { c.Namespaces[0].Replicas = []string{"missing"} }},
		{"duplicate replica", func(c *jlite.Config) { c.Namespaces[0].Replicas = []string{"replica", "replica"} }},
		{"owner as replica", func(c *jlite.Config) { c.Namespaces[0].Replicas = []string{"owner"} }},
		{"duplicate namespace", func(c *jlite.Config) { c.Namespaces = append(c.Namespaces, c.Namespaces[0]) }},
		{"conflicting owner", func(c *jlite.Config) {
			c.Namespaces = append(c.Namespaces, jlite.Assignment{Namespace: "project:alpha", Owner: "other"})
		}},
		{"zero limits", func(c *jlite.Config) { c.Limits = jlite.Limits{} }},
		{"negative wait", func(c *jlite.Config) { c.Limits.BatchWait = -1 }},
		{"negative limit", func(c *jlite.Config) { c.Limits.MaxValueBytes = -1 }},
		{"batch too small", func(c *jlite.Config) { c.Limits.MaxBatchBytes = c.Limits.MaxRequestBytes - 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testkit.Config()
			tc.edit(&c)
			if err := c.Validate(); !errors.Is(err, jlite.ErrInvalidConfig) {
				t.Fatalf("Validate = %v, want invalid config", err)
			}
		})
	}
}

func TestNamespaceRejectsUnsafeNames(t *testing.T) {
	for _, name := range []string{"", "a.b", "*", "a>", "a b", "a\n", "a/b", "a\\b", "a\x00", "é", "-a"} {
		c := testkit.Config()
		c.Namespaces[0].Namespace = name
		if err := c.Validate(); err == nil {
			t.Errorf("accepted namespace %q", name)
		}
	}
}

func TestConfiguredOwnerWritesAndAssignedNodesRead(t *testing.T) {
	c := testkit.Config()
	r := jlite.WriteRequest{RequestID: "request-1", Namespace: "project:alpha", Mutations: []jlite.Mutation{{Operation: jlite.Put, Key: "document", Value: []byte("hello")}}}
	if err := c.ValidateWrite(r); err != nil {
		t.Fatal(err)
	}
	c.NodeID = "replica"
	if err := c.ValidateWrite(r); !errors.Is(err, jlite.ErrNotOwner) {
		t.Fatalf("replica write = %v", err)
	}
	if err := c.ValidateRead(jlite.ReadRequest{Namespace: r.Namespace, Key: r.Mutations[0].Key}); err != nil {
		t.Fatal(err)
	}
	c.NodeID = "other"
	if err := c.ValidateRead(jlite.ReadRequest{Namespace: r.Namespace, Key: r.Mutations[0].Key}); !errors.Is(err, jlite.ErrNotAssigned) {
		t.Fatalf("unassigned read = %v", err)
	}
	c.NodeID = "owner"
	r.Namespace = "missing"
	if err := c.ValidateWrite(r); !errors.Is(err, jlite.ErrUnknownNamespace) {
		t.Fatalf("unknown namespace write = %v", err)
	}
}

func TestDefaultLimitsAreBounded(t *testing.T) {
	l := jlite.DefaultLimits()
	if l.MaxKeyBytes != 256 || l.MaxValueBytes != 64<<10 || l.MaxRequestBytes != 128<<10 ||
		l.MaxBatchOperations != 500 || l.MaxBatchBytes != 1<<20 || l.BatchWait != 0 {
		t.Fatalf("unexpected defaults: %+v", l)
	}
}

func TestReadFromPolicy(t *testing.T) {
	a := jlite.Assignment{Namespace: "notes", Owner: "a", Replicas: []string{"b"}}
	if got := a.Policy.Normalized().ReadFrom; got != "owner" {
		t.Fatalf("default %q", got)
	}
	for policy, valid := range map[jlite.NamespacePolicy]bool{
		{ReadFrom: "any"}:                   true,
		{ReadFrom: "any", Read: "at_least"}: true,
		{ReadFrom: "owner", Read: "owner"}:  true,
		{ReadFrom: "any", Read: "owner"}:    false,
		{ReadFrom: "nearest"}:               false,
	} {
		a.Policy = policy
		if err := a.ValidatePolicy(); (err == nil) != valid || !valid && !errors.Is(err, jlite.ErrInvalidConfig) {
			t.Fatalf("%+v: %v", policy, err)
		}
	}
}

func TestPolicyPresets(t *testing.T) {
	a := jlite.Assignment{Namespace: "notes", Owner: "a", Replicas: []string{"b", "c"}}
	readHeavy := jlite.NamespacePolicy{Replication: "owner-standby", Read: "local", ReadFrom: "any", Write: "local", Recovery: "none"}
	balanced := jlite.NamespacePolicy{Replication: "owner-standby", Read: "local", ReadFrom: "owner", Write: "replicated", RequiredStandbys: 1, Recovery: "none"}
	slow := balanced
	slow.TimeoutMS = 9000
	for policy, want := range map[jlite.NamespacePolicy]jlite.NamespacePolicy{
		{Preset: "read-heavy"}: readHeavy,
		{Preset: "read-heavy", ReadFrom: "any", Write: "local"}: readHeavy,
		{Preset: "balanced"}: balanced,
		{Preset: "balanced", Write: "replicated", RequiredStandbys: 1}: balanced,
		{Preset: "balanced", TimeoutMS: 9000}:                          slow,
	} {
		a.Policy = policy
		if got := policy.Normalized(); got != want || a.ValidatePolicy() != nil {
			t.Fatalf("%+v: %+v %v, want %+v", policy, got, a.ValidatePolicy(), want)
		}
	}
	for _, policy := range []jlite.NamespacePolicy{
		{Preset: "fast"},
		{Preset: "read-heavy", ReadFrom: "owner"},
		{Preset: "read-heavy", Read: "at_least"},
		{Preset: "read-heavy", RequiredStandbys: 1},
		{Preset: "read-heavy", TimeoutMS: 1000},
		{Preset: "balanced", Write: "local"},
		{Preset: "balanced", RequiredStandbys: 2},
	} {
		// A second pass must not turn a refused policy into a valid one.
		for range 2 {
			a.Policy = policy
			if err := a.ValidatePolicy(); !errors.Is(err, jlite.ErrInvalidConfig) {
				t.Fatalf("%+v: %v", policy, err)
			}
			policy = policy.Normalized()
		}
	}
	a.Replicas, a.Policy = nil, jlite.NamespacePolicy{Preset: "balanced"}
	if err := a.ValidatePolicy(); !errors.Is(err, jlite.ErrInvalidConfig) {
		t.Fatalf("balanced without a standby: %v", err)
	}
}
