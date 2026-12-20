package testkit

import (
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// StartJetStream owns a real, isolated server for this test. A caller can reuse
// its temporary store directory after shutdown to exercise durable recovery.
func StartJetStream(t *testing.T, storeDir string) *server.Server {
	t.Helper()
	s, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: -1,
		JetStream: true, StoreDir: storeDir,
		JetStreamMaxMemory: 8 << 20, JetStreamMaxStore: 16 << 20,
		NoLog: true, NoSigs: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		s.Shutdown()
		s.WaitForShutdown()
	})
	go s.Start()
	if !s.ReadyForConnections(5 * time.Second) {
		t.Fatal("temporary JetStream server did not become ready")
	}
	t.Logf("NATS %s ready on %s", server.VERSION, s.ClientURL())
	return s
}

// ConnectJetStream connects to url without reconnecting; the test closes
// the connection.
func ConnectJetStream(t *testing.T, url string) (*nats.Conn, jetstream.JetStream) {
	t.Helper()
	nc, err := nats.Connect(url, nats.Timeout(2*time.Second), nats.NoReconnect())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	return nc, js
}
