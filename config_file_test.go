package jlite_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"jlite"
)

const testConfigFile = `{
  "nodes": ["owner", "replica"],
  "namespaces": [
    {"namespace": "project:alpha", "owner": "owner", "replicas": ["replica"]},
    {"namespace": "project:beta", "owner": "replica"}
  ],
  "limits": {"max_value_bytes": 1024, "batch_wait": "25ms"}
}`

func TestLoadConfigAppliesDefaultsAndOverrides(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cluster.json")
	if err := os.WriteFile(path, []byte(testConfigFile), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := jlite.LoadConfig(path, "replica")
	if err != nil {
		t.Fatal(err)
	}
	want := jlite.DefaultLimits()
	want.MaxValueBytes, want.BatchWait = 1024, 25*time.Millisecond
	if c.NodeID != "replica" || len(c.Nodes) != 2 || len(c.Namespaces) != 2 || c.Namespaces[0].Replicas[0] != "replica" || c.Namespaces[1].Owner != "replica" || c.Limits != want {
		t.Fatalf("config: %+v", c)
	}
}

func TestParseConfigRejectsInvalidFiles(t *testing.T) {
	for name, tc := range map[string]struct{ data, node string }{
		"unknown field":    {`{"nodes":["owner"],"namespace":[]}`, "owner"},
		"trailing data":    {`{"nodes":["owner"]} {}`, "owner"},
		"unknown node":     {testConfigFile, "other"},
		"zero limit":       {`{"nodes":["owner"],"limits":{"max_key_bytes":0}}`, "owner"},
		"bad duration":     {`{"nodes":["owner"],"limits":{"batch_wait":"soon"}}`, "owner"},
		"unknown owner":    {`{"nodes":["owner"],"namespaces":[{"namespace":"a","owner":"b"}]}`, "owner"},
		"not a json value": {`nodes: [owner]`, "owner"},
	} {
		if _, err := jlite.ParseConfig([]byte(tc.data), tc.node); !errors.Is(err, jlite.ErrInvalidConfig) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
