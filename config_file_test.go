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

func TestConfigAddresses(t *testing.T) {
	file := func(addresses string) []byte {
		return []byte(`{"nodes":["a","b"],"addresses":` + addresses + `}`)
	}
	c, err := jlite.ParseConfig(file(`{"a":"a.example:6222","b":"[::1]:6223"}`), "a")
	if err != nil || c.Addresses["a"] != "a.example:6222" || c.Addresses["b"] != "[::1]:6223" {
		t.Fatalf("addresses: %v %v", c.Addresses, err)
	}
	for name, addresses := range map[string]string{
		"missing node": `{"a":"a.example:6222"}`,
		"unknown node": `{"a":"a.example:6222","b":"b.example:6222","c":"c.example:6222"}`,
		"no port":      `{"a":"a.example","b":"b.example:6222"}`,
		"no host":      `{"a":":6222","b":"b.example:6222"}`,
		"bad port":     `{"a":"a.example:70000","b":"b.example:6222"}`,
		"shared":       `{"a":"a.example:6222","b":"a.example:6222"}`,
	} {
		if _, err := jlite.ParseConfig(file(addresses), "a"); !errors.Is(err, jlite.ErrInvalidConfig) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
