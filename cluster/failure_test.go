package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
	"jlite/internal/testkit"
	"jlite/internal/transfer"
)

type failureProcess struct {
	Mode, Path, Broker string
	// Acks is the file mode "spanning" appends each acknowledged write to,
	// First the number of its first write.
	Acks  string
	First int
}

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
	if args.Mode == "spanning" {
		r, err := OpenRuntime(args.Path, spanCrashConfig(args.Broker), spanCrashOptions(args.Broker))
		testkit.Check(t, err)
		acks, err := os.OpenFile(args.Acks, os.O_WRONLY|os.O_APPEND, 0)
		testkit.Check(t, err)
		_, err = r.Write(ctx, spanSetup())
		testkit.Check(t, err)
		var next atomic.Int64
		next.Store(int64(args.First))
		for range spanCrashCallers {
			go func() {
				for {
					i := int(next.Add(1)) - 1
					_, err := r.Write(ctx, spanCrashWrite(i))
					if err == nil {
						_, err = fmt.Fprintln(acks, i)
					}
					if err != nil {
						fmt.Fprintf(os.Stderr, "write %d: %v\n", i, err)
						os.Exit(1)
					}
				}
			}()
		}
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

// spanCrashCallers is how many callers of the killed owner write at once.
const spanCrashCallers = 4

func spanCrashConfig(broker string) jlite.Config {
	c := testkit.LocalConfig()
	if broker != "" {
		c = testkit.Config()
	}
	c.Namespaces[0].Stores = storesConfig("owner").Namespaces[0].Stores
	return c
}

func spanCrashOptions(broker string) NodeOptions {
	o := DefaultNodeOptions()
	if broker != "" {
		o.Broker.URL, o.Broker.Username, o.Broker.Password = broker, "test", "password"
	}
	return o
}

// spanCrashWrite puts write i in main and in one, two or all of the stores,
// so that commits have every set of members with main.
func spanCrashWrite(i int) jlite.WriteRequest {
	req := spanWrite(fmt.Sprint("w", i))
	stores := req.Mutations[1:]
	req.Mutations = req.Mutations[:1:1]
	for s, m := range stores {
		if (i%7+1)&(1<<s) != 0 {
			req.Mutations = append(req.Mutations, m)
		}
	}
	return req
}

// The owner is killed at random points while it commits writes that span
// main and stores, and its namespace opens again: each write is there whole
// or not at all, and each acknowledged one is there. JLITE_CRASH_KILLS sets
// the kills per case; the default is a smoke test. Zova documents that a
// kill inside such a commit can leave a set it refuses to open for good
// (docs/concurrency.md, "A crash that leaves a set unusable"). The test
// counts those sets, and goes on with a new one.
func TestFailureSpanningCommitKill(t *testing.T) {
	kills := 10
	if v := os.Getenv("JLITE_CRASH_KILLS"); v != "" {
		var err error
		kills, err = strconv.Atoi(v)
		testkit.Check(t, err)
	}
	t.Run("local", func(t *testing.T) { testSpanningCommitKill(t, kills, false) })
	t.Run("replicating", func(t *testing.T) { testSpanningCommitKill(t, kills, true) })
}

func testSpanningCommitKill(t *testing.T, kills int, replicating bool) {
	// perSet bounds the kills one database takes, so that some hit a new
	// database and some one with history.
	const perSet = 50
	var acknowledged, unacknowledged, refused, done int
	start := time.Now()
	for done < kills {
		t.Run(fmt.Sprint("from-", done), func(t *testing.T) {
			var broker string
			if replicating {
				o, _ := recoveryCluster(t)
				broker = o.Broker.URL
			}
			dir, acks := t.TempDir(), filepath.Join(t.TempDir(), "acks")
			first, acked := 0, map[int]bool{}
			for range min(perSet, kills-done) {
				testkit.Check(t, os.WriteFile(acks, nil, 0o600))
				kill := startFailureProcess(t, failureProcess{Mode: "spanning", Path: dir, Broker: broker, Acks: acks, First: first})
				// Half of the kills hit the first commits after an open.
				time.Sleep(rand.N([]time.Duration{10 * time.Millisecond, 200 * time.Millisecond}[done%2]))
				kill()
				done++
				data, err := os.ReadFile(acks)
				testkit.Check(t, err)
				lines := strings.Fields(string(data))
				for _, line := range lines {
					i, err := strconv.Atoi(line)
					testkit.Check(t, err)
					acked[i] = true
				}
				acknowledged += len(lines)

				r, err := OpenRuntime(dir, spanCrashConfig(broker), spanCrashOptions(broker))
				testkit.Check(t, err)
				if _, err = r.node(testkit.Write().Namespace); err != nil {
					testkit.Check(t, r.Close())
					var refusal *zova.Error
					if !errors.As(err, &refusal) || refusal.Status != zova.StatusCommitSetNeedsRepair {
						t.Fatalf("open after kill %d: %v", done, err)
					}
					refused++
					t.Logf("kill %d left a refused set: %v", done, err)
					return
				}
				// Every caller can have had one write in flight.
				last := first + len(lines) + spanCrashCallers
				for i := first; i < last; i++ {
					if checkSpanCrash(t, r, i, acked[i]) && !acked[i] {
						unacknowledged++
					}
				}
				first = last
				testkit.Check(t, r.Close())
				if done%25 == 0 {
					t.Logf("progress: %d of %d kills, %d refused sets, %.0fs", done, kills, refused, time.Since(start).Seconds())
				}
			}
			// Later crashes and recoveries kept the earlier writes whole.
			r, err := OpenRuntime(dir, spanCrashConfig(broker), spanCrashOptions(broker))
			testkit.Check(t, err)
			defer func() { testkit.Check(t, r.Close()) }()
			for i := range first {
				checkSpanCrash(t, r, i, acked[i])
			}
		})
		if t.Failed() {
			t.FailNow()
		}
	}
	t.Logf("%d kills: %d acknowledged writes present, %d unacknowledged ones present and whole, %d refused sets",
		done, acknowledged, unacknowledged, refused)
}

// checkSpanCrash fails if a member of write i lacks it while another has it,
// or if it is missing altogether but must exist.
func checkSpanCrash(t *testing.T, r *Runtime, i int, must bool) (found bool) {
	t.Helper()
	key := fmt.Sprint("w", i)
	reads := spanReads(key)
	for at, m := range spanCrashWrite(i).Mutations {
		var read jlite.ReadRequest
		switch m.Operation {
		case jlite.Put:
			read = reads[0]
		case jlite.ObjectPut:
			read = reads[1]
		case jlite.VectorPut:
			read = reads[2]
		default:
			read = reads[3]
		}
		got, err := r.Get(read)
		testkit.Check(t, err)
		if at == 0 {
			found = got.Found
		}
		if got.Found != found || must && !got.Found {
			t.Fatalf("%s is torn or lost: found %v in %+v, main has it: %v, acknowledged: %v", key, got.Found, read, found, must)
		}
	}
	return found
}
