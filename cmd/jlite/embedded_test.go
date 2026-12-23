package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"testing"
	"time"

	"jlite"
	"jlite/internal/testkit"
)

// Three serve processes replicate among themselves without any broker, and
// each ends cleanly when it is interrupted.
func TestEmbeddedService(t *testing.T) {
	if node := os.Getenv("JLITE_TEST_EMBEDDED_CHILD"); node != "" {
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
		defer cancel()
		testkit.Check(t, run(ctx, []string{"serve", "--config", "cluster.json", "--node", node, "--data", node, "--socket", node + ".sock",
			"--tls-cert", node + ".crt", "--tls-key", node + ".key", "--tls-ca", "ca.crt", "--max-store", "68719476736"}))
		return
	}
	t.Run("static", func(t *testing.T) { embeddedService(t, "") })
	t.Run("managed", func(t *testing.T) { embeddedService(t, `"cluster_id":"service",`) })
}

func embeddedService(t *testing.T, managed string) {
	dir, err := os.MkdirTemp("", "jlite-embedded-")
	testkit.Check(t, err)
	t.Cleanup(func() { os.RemoveAll(dir) })
	nodes, issue := []string{"a", "b", "c"}, testkit.Authority(t)
	addresses, err := json.Marshal(testkit.LoopbackAddresses(t, nodes...))
	testkit.Check(t, err)
	write := func(name string, content []byte) {
		t.Helper()
		testkit.Check(t, os.WriteFile(filepath.Join(dir, name), content, 0600))
	}
	write("cluster.json", []byte(`{`+managed+`"nodes":["a","b","c"],"addresses":`+string(addresses)+`,
		"namespaces":[{"namespace":"test","owner":"a","replicas":["b"],"policy":{"read":"at_least","write":"applied","required_standbys":1}}]}`))
	for _, node := range nodes {
		cert, key, ca := issue(node)
		write(node+".crt", cert)
		write(node+".key", key)
		write("ca.crt", ca)
		cmd := exec.Command(os.Args[0], "-test.run=^TestEmbeddedService$", "-test.timeout=90s")
		cmd.Dir, cmd.Stderr, cmd.Stdout = dir, os.Stderr, os.Stdout
		cmd.Env = append(os.Environ(), "JLITE_TEST_EMBEDDED_CHILD="+node, "JLITE_NATS_URL=", "JLITE_CLUSTER_PASSWORD=peers")
		testkit.Check(t, cmd.Start())
		t.Cleanup(func() {
			_ = cmd.Process.Signal(os.Interrupt)
			if err := cmd.Wait(); err != nil {
				t.Errorf("%s shutdown: %v", node, err)
			}
		})
	}
	request := func(node string, c command) response {
		t.Helper()
		c.Namespace = "test"
		deadline := time.Now().Add(60 * time.Second)
		for {
			res, err := requestSocket(filepath.Join(dir, node+".sock"), c)
			if err == nil && res.Error == "" {
				return res
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s %s: %s %v", node, c.Operation, res.Error, err)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	put := request("c", command{Operation: "put", Key: "hello", RequestID: "one", Value: "world"})
	if put.Write == nil || put.Write.Acknowledged != "applied" {
		t.Fatalf("put: %+v", put.Write)
	}
	got := request("b", command{Operation: "get", Key: "hello", CommitToken: put.Write.CommitToken})
	if got.Read == nil || string(got.Read.Value) != "world" {
		t.Fatalf("get: %+v", got.Read)
	}
}

func TestEmbeddedServiceOptions(t *testing.T) {
	t.Setenv("JLITE_NATS_URL", "")
	t.Setenv("JLITE_CLUSTER_PASSWORD", "peers")
	dir := t.TempDir()
	config, cert := filepath.Join(dir, "cluster.json"), filepath.Join(dir, "a.crt")
	testkit.Check(t, os.WriteFile(config, []byte(`{"nodes":["a","b"],"addresses":{"a":"a.example:6222","b":"b.example:6222"}}`), 0600))
	testkit.Check(t, os.WriteFile(cert, []byte("not a certificate"), 0600))
	for name, flags := range map[string][]string{
		"no TLS":           nil,
		"certificate only": {"--tls-cert", cert},
		"bad certificate":  {"--tls-cert", cert, "--tls-key", cert, "--tls-ca", cert},
		"negative store":   {"--max-store", "-1"},
	} {
		// A cancelled context: options are refused before anything starts.
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		args := append([]string{"serve", "--config", config, "--node", "a", "--data", filepath.Join(dir, "data"), "--socket", filepath.Join(dir, "s")}, flags...)
		if err := run(ctx, args); !errors.Is(err, jlite.ErrInvalidConfig) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
