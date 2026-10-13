package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"jlite"
)

func TestLocalSocketWriteStatusReadAndShutdown(t *testing.T) {
	opts, err := brokerOptions(t.TempDir(), demoConfig("owner"), map[string]string{"owner": "test-owner", "replica": "test-replica", "other": "test-other"})
	if err != nil {
		t.Fatal(err)
	}
	opts.Port = -1
	s, err := server.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	s.Start()
	defer s.Shutdown()
	if !s.ReadyForConnections(3 * time.Second) {
		t.Fatal("broker not ready")
	}
	o := jlite.DefaultNodeOptions()
	o.Replica.Connection.URL = s.ClientURL()
	o.Replica.Connection.Username = "owner"
	o.Replica.Connection.Password = "test-owner"
	n, err := jlite.OpenRuntime(t.TempDir(), demoConfig("owner"), o)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dir, err := os.MkdirTemp("", "jlite-sock-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	socket := filepath.Join(dir, "control.sock")
	done := make(chan error, 1)
	go func() { done <- serveSocket(ctx, socket, n) }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		select {
		case err := <-done:
			t.Fatalf("socket startup: %v", err)
		default:
		}
		if _, err := os.Stat(socket); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("missing socket")
		}
		time.Sleep(10 * time.Millisecond)
	}
	stat, err := os.Stat(socket)
	if err != nil || stat.Mode().Perm() != 0600 {
		t.Fatalf("socket permissions: %v %v", stat, err)
	}
	reply, err := requestSocket(socket, command{Operation: "put", RequestID: "test", Key: "doc", Value: "hello"})
	if err != nil || reply.Error != "" || reply.Write == nil || reply.Write.Sequence != 1 {
		t.Fatalf("write response: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "get", Key: "doc"})
	if err != nil || reply.Error != "" || reply.Read == nil || string(reply.Read.Value) != "hello" {
		t.Fatalf("read response: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "get", Key: "doc", MinSequence: 1, Namespace: demoNamespace})
	if err != nil || reply.Error != "" || reply.Read == nil || reply.Read.AppliedSequence != 1 {
		t.Fatalf("read at sequence: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "get", Key: "doc", Namespace: "project:missing"})
	if err != nil || reply.Error == "" {
		t.Fatalf("unknown namespace: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "namespaces"})
	if err != nil || len(reply.Namespaces) != 1 || reply.Namespaces[0].Namespace != demoNamespace {
		t.Fatalf("namespaces: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "status"})
	if err != nil || reply.Status == nil || reply.Status.LocalSequence != 1 {
		t.Fatalf("status: %+v %v", reply, err)
	}
	reply, err = requestSocket(socket, command{Operation: "invalid"})
	if err != nil || reply.Error == "" {
		t.Fatalf("invalid request: %+v %v", reply, err)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("socket shutdown hung")
	}
	if _, err := os.Stat(socket); !os.IsNotExist(err) {
		t.Fatalf("socket not removed: %v", err)
	}
}

func TestBrokerUsersFollowClusterFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cluster.json")
	file := `{"nodes":["node-1","node-2"],"namespaces":[{"namespace":"a","owner":"node-1","replicas":["node-2"]},{"namespace":"b","owner":"node-2"}]}`
	if err := os.WriteFile(path, []byte(file), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := jlite.LoadConfig(path, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("NODE_1_PASSWORD", "one")
	t.Setenv("NODE_2_PASSWORD", "two")
	passwords, err := brokerPasswords(cfg.Nodes)
	if err != nil {
		t.Fatal(err)
	}
	o, err := brokerOptions(t.TempDir(), cfg, passwords)
	if err != nil || len(o.Users) != 2 || o.Users[1].Username != "node-2" || o.Users[1].Password != "two" {
		t.Fatalf("broker users: %+v %v", o, err)
	}
	subject, _ := jlite.ChangeSubject("b")
	var owns bool
	for _, allowed := range o.Users[1].Permissions.Publish.Allow {
		owns = owns || allowed == subject
	}
	if !owns || len(o.Users[1].Permissions.Subscribe.Allow) != 2 {
		t.Fatalf("node-2 permissions: %+v", o.Users[1].Permissions)
	}
	if _, err := brokerPasswords([]string{"a-b", "a_b"}); err == nil {
		t.Fatal("colliding password variables accepted")
	}
}
