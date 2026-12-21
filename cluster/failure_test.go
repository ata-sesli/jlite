package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"jlite"
	"jlite/internal/testkit"
	"jlite/internal/transfer"
)

type failureProcess struct{ Mode, Path, Broker string }

// The child reaches an explicit boundary, reports readiness through FD 3,
// then waits on stdin. Only its parent kills it, and Wait proves SIGKILL.
func startFailureProcess(t *testing.T, args failureProcess) func() {
	t.Helper()
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestFailureProcess$", "-test.timeout=20s")
	cmd.Env = append(os.Environ(), "JLITE_FAILURE_CHILD=1")
	cmd.ExtraFiles = []*os.File{write}
	var logs bytes.Buffer
	cmd.Stdout, cmd.Stderr = &logs, &logs
	input, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		read.Close()
		write.Close()
		input.Close()
		t.Fatal(err)
	}
	write.Close()
	waited := false
	kill := func() error {
		if waited {
			return nil
		}
		waited = true
		_ = cmd.Process.Kill()
		err := cmd.Wait()
		input.Close()
		read.Close()
		return err
	}
	t.Cleanup(func() { _ = kill() })
	if err := json.NewEncoder(input).Encode(args); err != nil {
		_ = kill()
		t.Fatal(err)
	}
	ready := make(chan error, 1)
	go func() {
		var b [1]byte
		_, err := io.ReadFull(read, b[:])
		if err == nil && b[0] != 1 {
			err = errors.New("invalid barrier")
		}
		ready <- err
	}()
	select {
	case err := <-ready:
		if err != nil {
			_ = kill()
			t.Fatalf("child failed before %s barrier: %v\n%s", args.Mode, err, logs.String())
		}
	case <-time.After(10 * time.Second):
		_ = kill()
		t.Fatalf("child timed out before %s barrier:\n%s", args.Mode, logs.String())
	}
	t.Logf("child paused at %s", args.Mode)
	return func() {
		err := kill()
		var exit *exec.ExitError
		if !errors.As(err, &exit) {
			t.Fatalf("child was not killed: %v\n%s", err, logs.String())
		}
		status, ok := exit.Sys().(syscall.WaitStatus)
		if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
			t.Fatalf("unexpected child exit: %v\n%s", err, logs.String())
		}
	}
}

func TestFailureProcess(t *testing.T) {
	if os.Getenv("JLITE_FAILURE_CHILD") != "1" {
		t.Skip("subprocess helper")
	}
	var args failureProcess
	if err := json.NewDecoder(os.Stdin).Decode(&args); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if args.Mode == "refresh" {
		o := DefaultNodeOptions()
		o.Broker.URL, o.Broker.Username, o.Broker.Password = args.Broker, "test", "password"
		r, err := OpenRuntime(args.Path, testkit.Config(), o)
		testkit.Check(t, err)
		n, err := r.node(testkit.Write().Namespace)
		testkit.Check(t, err)
		n.link.cancel()
		<-n.link.done
		_, err = r.Write(ctx, testkit.Write())
		testkit.Check(t, err)
		// Force multiple frames and interrupt the upload after exactly one.
		for i := 0; i < 6; i++ {
			req := testkit.Write()
			req.RequestID = fmt.Sprintf("fill-%d", i)
			req.Mutations[0].Key = req.RequestID
			req.Mutations[0].Value = bytes.Repeat([]byte{byte(i)}, 60<<10)
			_, err = r.Write(ctx, req)
			testkit.Check(t, err)
		}
		l := n.link
		testkit.Check(t, l.beginRefresh(ctx, false))
		work := l.refresh
		tmp := filepath.Join(filepath.Dir(l.path), work.Dir)
		f, err := os.CreateTemp(tmp, "crash-test-*")
		testkit.Check(t, err)
		testkit.Check(t, transfer.PackBootstrap(ctx, filepath.Join(tmp, "data"), f))
		info, err := f.Stat()
		testkit.Check(t, err)
		if info.Size() <= transfer.Chunk {
			t.Fatal("expected multiple frames")
		}
		id := l.base
		id.Number = work.Next.Cut
		err = id.Frames(f, streamLimit, func(frame []byte) error {
			_, err := l.js.Publish(ctx, id.Subject(), frame)
			testkit.Check(t, err)
			return io.EOF
		})
		if !errors.Is(err, io.EOF) {
			t.Fatal(err)
		}
		testkit.Check(t, f.Close())
		failureBarrier(t)
		return
	}
	w := openTestWriter(t, args.Path, testkit.LocalConfig(), jlite.DefaultWriterOptions())
	if _, err := w.Write(ctx, testkit.Write()); err != nil {
		t.Fatal(err)
	}
	if args.Mode == "uncommitted" {
		if err := w.DB().BeginImmediate(); err != nil {
			t.Fatal(err)
		}
		if err := w.DB().Exec("DELETE FROM jlite_records; DELETE FROM jlite_requests"); err != nil {
			t.Fatal(err)
		}
	}
	failureBarrier(t)
}

func failureBarrier(t *testing.T) {
	barrier := os.NewFile(3, "failure-barrier")
	if _, err := barrier.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	barrier.Close()
	// No Close, Commit, Rollback or deferred cleanup before the kill.
	if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
		t.Fatal(err)
	}
	t.Fatal("parent released barrier without killing child")
}

func TestFailureOwnerCrashRecovery(t *testing.T) {
	for _, mode := range []string{"committed", "uncommitted"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "owner.zova")
			kill := startFailureProcess(t, failureProcess{Mode: mode, Path: path})
			kill()
			w := openTestWriter(t, path, testkit.LocalConfig(), jlite.DefaultWriterOptions())
			r := testkit.Write()
			got, err := w.Get(jlite.ReadRequest{Namespace: r.Namespace, Key: r.Mutations[0].Key})
			if err != nil || !got.Found || !bytes.Equal(got.Value, r.Mutations[0].Value) {
				t.Fatalf("crash recovery: %+v %v", got, err)
			}
			if retry, err := w.Write(t.Context(), r); err != nil || retry.Sequence != 1 {
				t.Fatalf("lost retry state: %+v %v", retry, err)
			}
		})
	}
}
