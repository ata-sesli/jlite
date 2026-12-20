package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats-server/v2/server"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
)

// TestAuthorityCostDiagnostic measures managed owner writes. It uses only
// APIs that predate authority confirmation, so the same file runs against
// the baseline revision for comparison.
func TestAuthorityCostDiagnostic(t *testing.T) {
	out := os.Getenv("JLITE_AUTHORITY_DIAGNOSTIC_OUTPUT")
	if out == "" {
		t.Skip("opt-in authority confirmation measurement")
	}
	const requests, warmup, repetitions, valueBytes = 1024, 16, 3, 256
	const ns = "project:alpha"
	type sample struct {
		Callers, Mutations, Repetition, Requests int
		WriteSeconds, RequestsPerSecond          float64
		MutationsPerSecond, PublishedSeconds     float64
		Latency                                  testkit.BenchmarkPercentiles
	}
	var results []sample
	value := bytes.Repeat([]byte{0x5a}, valueBytes)
	started := time.Now()
	for _, mutations := range []int{1, 32} {
		for _, callers := range []int{1, 8, 64} {
			for rep := range repetitions {
				s, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), SyncAlways: true, NoLog: true, NoSigs: true, Username: "test", Password: "password"})
				testkit.Check(t, err)
				go s.Start()
				if !s.ReadyForConnections(5 * time.Second) {
					t.Fatal("broker startup")
				}
				o := DefaultNodeOptions()
				o.Broker.URL, o.Broker.Username, o.Broker.Password = s.ClientURL(), "test", "password"
				o.RefreshBytes = 0
				r, err := OpenRuntime(t.TempDir(), managedConfig("owner"), o)
				testkit.Check(t, err)
				ctx := context.Background()
				var mu sync.Mutex
				var last uint64
				write := func(id string) {
					req := jlite.WriteRequest{RequestID: id, Namespace: ns}
					for m := range mutations {
						req.Mutations = append(req.Mutations, jlite.Mutation{Operation: jlite.Put, Key: fmt.Sprintf("%s-%d", id, m), Value: value})
					}
					v, err := r.Write(ctx, req)
					if err == nil {
						var pos zova.ReplicationPosition
						if pos, err = engine.DecodeToken(v.CommitToken); err == nil {
							mu.Lock()
							last = max(last, pos.K)
							mu.Unlock()
						}
					}
					if err != nil {
						t.Error(err)
					}
				}
				for i := range warmup {
					write(fmt.Sprintf("w%d", i))
				}
				latency := make([][]time.Duration, callers)
				var wg sync.WaitGroup
				begin := time.Now()
				for c := range callers {
					wg.Go(func() {
						for i := c; i < requests; i += callers {
							before := time.Now()
							write(fmt.Sprintf("r%d", i))
							latency[c] = append(latency[c], time.Since(before))
						}
					})
				}
				wg.Wait()
				written := time.Since(begin)
				for {
					st, err := r.Status(ns)
					testkit.Check(t, err)
					if st.Published >= last {
						break
					}
					time.Sleep(time.Millisecond)
				}
				published := time.Since(begin)
				testkit.Check(t, r.Close())
				s.Shutdown()
				s.WaitForShutdown()
				var all []time.Duration
				for _, l := range latency {
					all = append(all, l...)
				}
				x := sample{callers, mutations, rep, requests, written.Seconds(), requests / written.Seconds(),
					float64(requests*mutations) / written.Seconds(), published.Seconds(), testkit.BenchmarkLatency(all)}
				results = append(results, x)
				t.Logf("progress: mutations=%d callers=%d rep=%d req/s=%.0f p50=%.2fms p99=%.2fms published=%.2fs elapsed=%.0fs",
					mutations, callers, rep, x.RequestsPerSecond, x.Latency.P50MS, x.Latency.P99MS, x.PublishedSeconds, time.Since(started).Seconds())
			}
		}
	}
	data, err := json.MarshalIndent(results, "", "  ")
	testkit.Check(t, err)
	testkit.Check(t, os.WriteFile(out, append(data, '\n'), 0600))
}
