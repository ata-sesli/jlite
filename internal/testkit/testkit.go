package testkit

import (
	"context"
	"sort"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
)

// Check fails the test on err.
func Check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// Pattern returns n bytes of a deterministic test pattern.
func Pattern(n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = byte(i*7 + i/251)
	}
	return out
}

// ReadObjectBytes reads a whole object range by range.
func ReadObjectBytes(t *testing.T, ctx context.Context, read func(context.Context, jlite.ReadRequest) (jlite.ReadResult, error), store, id string, min uint64) []byte {
	t.Helper()
	var out []byte
	for {
		got, err := read(ctx, jlite.ReadRequest{Namespace: Write().Namespace, Store: store, Object: id, Offset: uint64(len(out)), MinSequence: min})
		Check(t, err)
		if !got.Found || got.Object == nil {
			t.Fatalf("object %s missing: %+v", id, got)
		}
		out = append(out, got.Value...)
		if uint64(len(out)) == got.Object.Size {
			return out
		}
		if len(got.Value) == 0 {
			t.Fatalf("empty range at %d of %d", len(out), got.Object.Size)
		}
	}
}

// QueryInt returns the integer the first row of sql holds.
func QueryInt(t *testing.T, db *zova.DB, sql string) int64 {
	t.Helper()
	stmt, err := db.Prepare(sql)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := stmt.Close(); err != nil {
			t.Error(err)
		}
	}()
	step, err := stmt.Step()
	if err != nil || step != zova.StepRow {
		t.Fatalf("query step = %v, %v", step, err)
	}
	value, err := stmt.ColumnInt64(0)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

// BenchmarkPercentiles are latency percentiles in milliseconds.
type BenchmarkPercentiles struct{ P50MS, P95MS, P99MS float64 }

// BenchmarkLatency returns the nearest-rank percentiles of values.
func BenchmarkLatency(values []time.Duration) BenchmarkPercentiles {
	if len(values) == 0 {
		return BenchmarkPercentiles{}
	}
	copy := append([]time.Duration(nil), values...)
	sort.Slice(copy, func(i, j int) bool { return copy[i] < copy[j] })
	rank := func(p int) float64 {
		i := (len(copy)*p+99)/100 - 1
		return float64(copy[i]) / float64(time.Millisecond)
	}
	return BenchmarkPercentiles{rank(50), rank(95), rank(99)}
}
