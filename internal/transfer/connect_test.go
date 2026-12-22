package transfer

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
)

// TestUnansweredStreamRequest covers a broker that leaves a stream request
// without a reply, as JetStream does while a new stream elects its leader.
// The request must be sent again well before the caller's own deadline.
func TestUnansweredStreamRequest(t *testing.T) {
	s, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true, Username: "test", Password: "password"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
	go s.Start()
	if !s.ReadyForConnections(5 * time.Second) {
		t.Fatal("broker startup")
	}
	nc, js, err := ConnectBroker(jlite.ConnectionOptions{URL: s.ClientURL(), Username: "test", Password: "password", RequestTimeout: 5 * time.Second}, "_TEST_REPLY")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)

	// This responder stands in for JetStream. It drops one request after
	// each call of drop.
	dropped := make(chan struct{}, 1)
	drop := func() { dropped <- struct{}{} }
	if _, err = nc.Subscribe("$JS.API.STREAM.*.events", func(m *nats.Msg) {
		select {
		case <-dropped:
		default:
			_ = m.Respond([]byte(`{"config":{"name":"events","max_bytes":1048576},"state":{}}`))
		}
	}); err != nil {
		t.Fatal(err)
	}

	stream, err := js.Stream(t.Context(), "events")
	if err != nil {
		t.Fatal(err)
	}
	for name, request := range map[string]func(context.Context) error{
		"lookup": func(ctx context.Context) error {
			_, err := js.Stream(ctx, "events")
			return err
		},
		"create": func(ctx context.Context) error {
			_, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "events"})
			return err
		},
		"state": func(ctx context.Context) error {
			return testTransfer().reserve(ctx, js, stream, 1)
		},
	} {
		drop()
		ctx, cancel := context.WithTimeout(t.Context(), 3*transferRead)
		start := time.Now()
		err := request(ctx)
		cancel()
		if err != nil {
			t.Errorf("%s: %v after %v", name, err, time.Since(start))
		}
	}
}
