package engine

import (
	"errors"
	"path/filepath"
	"testing"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/testkit"
)

func TestRecoveryBackpressureReleasesWriter(t *testing.T) {
	path := filepath.Join(t.TempDir(), "main.zova")
	w := openTestWriter(t, path, testkit.LocalConfig(), jlite.DefaultWriterOptions())
	opts := zova.ReplicationOptions{Policy: zova.ReplicationPolicyBackpressure, CopyLagLimitBytes: 1}
	// Enabling replication can itself leave history adoption work to copy.
	// Install the one-byte budget only once the first write is durable.
	testkit.Check(t, w.db.EnableReplication(zova.ReplicationOptions{Policy: zova.ReplicationPolicyBackpressure}))
	_, err := w.Write(t.Context(), testkit.Write())
	testkit.Check(t, err)
	testkit.Check(t, w.db.SetReplicationOptions(opts))
	second := testkit.Write()
	second.RequestID = "blocked"
	_, err = w.Write(t.Context(), second)
	var ze *zova.Error
	if !errors.As(err, &ze) || ze.Status != zova.StatusReplicationBackpressure || errors.Is(err, jlite.ErrWriterFailed) {
		t.Fatalf("blocked write: %v", err)
	}
	testkit.Check(t, w.db.SetReplicationOptions(zova.ReplicationOptions{Policy: zova.ReplicationPolicyBackpressure}))
	result, err := w.Write(t.Context(), second)
	testkit.Check(t, err)
	if result.Sequence != 2 {
		t.Fatalf("retry: %+v", result)
	}
}
