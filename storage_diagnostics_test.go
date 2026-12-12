package jlite

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"
)

type benchmarkPercentiles struct{ P50MS, P95MS, P99MS float64 }

func benchmarkLatency(values []time.Duration) benchmarkPercentiles {
	if len(values) == 0 {
		return benchmarkPercentiles{}
	}
	copy := append([]time.Duration(nil), values...)
	sort.Slice(copy, func(i, j int) bool { return copy[i] < copy[j] })
	rank := func(p int) float64 {
		i := (len(copy)*p+99)/100 - 1
		return float64(copy[i]) / float64(time.Millisecond)
	}
	return benchmarkPercentiles{rank(50), rank(95), rank(99)}
}

type callTiming struct {
	Calls   int
	TotalMS float64
}

type diagnosticTiming struct {
	callTiming
	Latency benchmarkPercentiles
}

func summarizeDiagnosticTiming(values []time.Duration) diagnosticTiming {
	var total time.Duration
	for _, x := range values {
		total += x
	}
	return diagnosticTiming{callTiming{len(values), float64(total) / float64(time.Millisecond)}, benchmarkLatency(values)}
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
