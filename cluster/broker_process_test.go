package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"
	"jlite/internal/testkit"
	"jlite/internal/transfer"
)

type peerConfig struct {
	Index, Port int
	Dir         string
	Routes      []int
}

// One child process per Raft peer. All peers are on one Fedora host.
func brokerChild(t *testing.T, raw string) {
	var p peerConfig
	testkit.Check(t, json.Unmarshal([]byte(raw), &p))
	var routes []*url.URL
	for _, port := range p.Routes {
		routes = append(routes, &url.URL{Scheme: "nats-route", Host: fmt.Sprintf("127.0.0.1:%d", port)})
	}
	s, err := server.NewServer(&server.Options{ServerName: fmt.Sprintf("switch%d", p.Index), Host: "127.0.0.1", Port: p.Port, JetStream: true, StoreDir: p.Dir, SyncAlways: true, NoLog: true, NoSigs: true, Username: "test", Password: "password", Routes: routes, Cluster: server.ClusterOpts{Name: "switch", Host: "127.0.0.1", Port: p.Routes[p.Index]}})
	testkit.Check(t, err)
	go s.Start()
	if !s.ReadyForConnections(10 * time.Second) {
		t.Fatal("broker startup")
	}
	s.WaitForShutdown()
}

func processBrokers(t *testing.T) (NodeOptions, func(...string)) {
	t.Helper()
	var listeners []net.Listener
	port := func() int {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		testkit.Check(t, err)
		listeners = append(listeners, l)
		return l.Addr().(*net.TCPAddr).Port
	}
	routes := []int{port(), port(), port()}
	var configs []peerConfig
	for i := range 3 {
		configs = append(configs, peerConfig{Index: i, Port: port(), Dir: t.TempDir(), Routes: routes})
	}
	for _, l := range listeners {
		testkit.Check(t, l.Close())
	}
	o := DefaultNodeOptions()
	o.Broker.URL = fmt.Sprintf("nats://127.0.0.1:%d", configs[0].Port)
	o.Broker.Username, o.Broker.Password = "test", "password"
	var children []*exec.Cmd
	stop := func() {
		for _, cmd := range children {
			_ = cmd.Process.Kill()
		}
		for _, cmd := range children {
			_ = cmd.Wait()
		}
		children = nil
	}
	t.Cleanup(stop)
	start := func(required ...string) {
		stop()
		for _, cfg := range configs {
			raw, err := json.Marshal(cfg)
			testkit.Check(t, err)
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSuccessorRouting$", "-test.timeout=3m")
			cmd.Env = append(os.Environ(), "JLITE_PEER="+string(raw))
			cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
			testkit.Check(t, cmd.Start())
			children = append(children, cmd)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
		defer cancel()
		for {
			nc, js, err := transfer.ConnectBroker(o.Broker, "_JLITE_REPLY.peers")
			if err == nil {
				if len(required) == 0 {
					step, end := context.WithTimeout(ctx, 2*time.Second)
					_, err = js.CreateStream(step, jetstream.StreamConfig{Name: "SWITCH_READY", Subjects: []string{"ready"}, Replicas: 3})
					end()
				} else {
					for _, name := range required {
						step, end := context.WithTimeout(ctx, time.Second)
						var s jetstream.Stream
						s, err = js.Stream(step, name)
						end()
						if err != nil {
							break
						}
						info := s.CachedInfo()
						if info.Config.Replicas != 3 || info.Cluster == nil || info.Cluster.Leader == "" || info.State.Msgs == 0 {
							err = fmt.Errorf("stream %s not recovered", name)
							break
						}
					}
				}
				nc.Close()
				if err == nil {
					t.Logf("three broker processes ready, checked %d recovered streams", len(required))
					return
				}
			}
			if ctx.Err() != nil {
				t.Fatal(err)
			}
			time.Sleep(150 * time.Millisecond)
		}
	}
	start()
	return o, start
}
