package jlite_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"jlite/internal/testkit"
)

type callTiming struct {
	Calls   int
	TotalMS float64
}

type diagnosticTiming struct {
	callTiming
	Latency testkit.BenchmarkPercentiles
}

func summarizeDiagnosticTiming(values []time.Duration) diagnosticTiming {
	var total time.Duration
	for _, x := range values {
		total += x
	}
	return diagnosticTiming{callTiming{len(values), float64(total) / float64(time.Millisecond)}, testkit.BenchmarkLatency(values)}
}

func TestDurableStorageDiagnostic(t *testing.T) {
	if os.Getenv("JLITE_STORAGE_DIAGNOSTIC_OUTPUT") == "" {
		t.Skip("opt-in storage component measurement")
	}
	f, err := os.Create(filepath.Join(t.TempDir(), "sync.dat"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	const operations = 1000
	payload := bytes.Repeat([]byte{0x5a}, 1640)
	latency := make([]time.Duration, 0, operations)
	started := time.Now()
	for i := range operations {
		before := time.Now()
		if _, err := f.Write(payload); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		latency = append(latency, time.Since(before))
		if (i+1)%250 == 0 {
			t.Logf("storage progress: synced=%d elapsed=%.1fs", i+1, time.Since(started).Seconds())
		}
	}
	elapsed := time.Since(started)
	result := struct {
		Operations, PayloadBytes int
		Seconds, OpsPerSecond    float64
		WriteAndSync             diagnosticTiming
	}{operations, len(payload), elapsed.Seconds(), float64(operations) / elapsed.Seconds(), summarizeDiagnosticTiming(latency)}
	t.Logf("storage result: %+v", result)
	data, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(os.Getenv("JLITE_STORAGE_DIAGNOSTIC_OUTPUT"), append(data, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
}
