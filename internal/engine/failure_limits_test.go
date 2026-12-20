package engine

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"jlite"
	"jlite/internal/testkit"
)

func TestFailureBoundedOverloadAndRecovery(t *testing.T) {
	for _, mode := range []string{"count", "bytes"} {
		t.Run(mode, func(t *testing.T) {
			cfg := testkit.LocalConfig()
			cfg.Limits.MaxRequestBytes = 512
			cfg.Limits.BatchWait = time.Hour
			opts := jlite.DefaultWriterOptions()
			opts.MaxPendingOperations = 4
			opts.MaxPendingBytes = 1280

			if mode == "bytes" {
				opts.MaxPendingOperations = 16
				opts.MaxPendingBytes = 640
			}
			path := filepath.Join(t.TempDir(), "owner.zova")
			w := openTestWriter(t, path, cfg, opts)
			var pending []*QueuedWrite
			var submitted []jlite.WriteRequest
			for i := range 16 {
				r := testkit.Write()
				r.RequestID = fmt.Sprintf("queued-%d", i)
				r.Mutations[0].Key = fmt.Sprintf("key-%d", i)
				q, err := w.Admit(context.Background(), r)
				if errors.Is(err, jlite.ErrAdmissionFull) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				pending = append(pending, q)
				submitted = append(submitted, r)
			}
			if len(pending) == 0 || len(pending) > opts.MaxPendingOperations {
				t.Fatal("invalid admitted count")
			}
			// Sustained rejected traffic must not accumulate queue/in-flight entries.
			for i := range 1000 {
				r := testkit.Write()
				r.RequestID = fmt.Sprintf("rejected-%d", i)
				if _, err := w.Write(context.Background(), r); !errors.Is(err, jlite.ErrAdmissionFull) {
					t.Fatalf("overload admission: %v", err)
				}
			}
			state, err := w.State()
			if err != nil || state.PendingOperations != len(pending) || state.PendingBytes > opts.MaxPendingBytes || state.Sequence != 0 {
				t.Fatalf("queue bounds: %+v %v", state, err)
			}
			if mode == "count" && len(pending) != opts.MaxPendingOperations {
				t.Fatalf("count saturation not reached: %d", len(pending))
			}
			if mode == "bytes" && len(pending) >= opts.MaxPendingOperations {
				t.Fatal("test did not saturate byte limit first")
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			var accepted []jlite.WriteRequest
			for i, q := range pending {
				outcome := <-q.reply
				if outcome.err != nil || outcome.result.Sequence != uint64(len(accepted)+1) {
					t.Fatalf("batch saturation result: %+v", outcome)
				}
				accepted = append(accepted, submitted[i])
			}
			cfg.Limits.BatchWait = time.Millisecond
			w = openTestWriter(t, path, cfg, opts)
			for i, r := range accepted {
				if result, err := w.Write(context.Background(), r); err != nil || result.Sequence != uint64(i+1) {
					t.Fatalf("retry: %+v %v", result, err)
				}
			}
			state, err = w.State()
			if err != nil || state.Sequence != uint64(len(accepted)) || state.PendingOperations != 0 || state.PendingBytes != 0 {
				t.Fatalf("after restart: %+v %v", state, err)
			}
		})
	}
}
