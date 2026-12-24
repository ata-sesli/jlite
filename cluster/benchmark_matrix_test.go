package cluster

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	rand "math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats-server/v2/server"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/testkit"
)

// The benchmark matrix measures the Phase 12 rows on one host. It is
// opt-in: JLITE_BENCHMARK_OUTPUT names the JSON results file and
// JLITE_BENCHMARK_ROWS optionally selects rows by number, such as "4,14".
// Each sample starts from fresh storage and brokers, warms up, then drives
// requests from concurrent callers. Run it without the race detector.
const (
	benchNS       = "project:alpha"
	benchRequests = 512
	benchCallers  = 8
	benchWarmup   = 16
	benchReps     = 3
)

type benchSample struct {
	Row               int
	Case              string
	Repetition        int
	Requests, Callers int
	Seconds           float64
	RequestsPerSecond float64
	Latency           testkit.BenchmarkPercentiles
	// PublishedSeconds runs from the first request until the owner has
	// published the last write; ReplicatedSeconds until every running
	// standby has applied it.
	PublishedSeconds  float64            `json:",omitempty"`
	ReplicatedSeconds float64            `json:",omitempty"`
	Extra             map[string]float64 `json:",omitempty"`
}

type benchRun struct {
	start   time.Time
	elapsed time.Duration
	latency []time.Duration
	done    atomic.Int64
	lastK   atomic.Uint64
}

func (r *benchRun) sample() benchSample {
	return benchSample{Requests: len(r.latency), Seconds: r.elapsed.Seconds(),
		RequestsPerSecond: float64(len(r.latency)) / r.elapsed.Seconds(), Latency: testkit.BenchmarkLatency(r.latency)}
}

// benchDrive spreads requests over callers. do returns the request's commit
// token, if any, so that convergence can wait for the last write.
func benchDrive(t *testing.T, run *benchRun, requests, callers int, do func(i int) (string, error)) {
	t.Helper()
	latency := make([][]time.Duration, callers)
	var wg sync.WaitGroup
	run.start = time.Now()
	for c := range callers {
		wg.Go(func() {
			for i := c; i < requests; i += callers {
				before := time.Now()
				token, err := do(i)
				if err != nil {
					t.Errorf("request %d: %v", i, err)
					return
				}
				latency[c] = append(latency[c], time.Since(before))
				if token != "" {
					pos, err := engine.DecodeToken(token)
					if err != nil {
						t.Errorf("request %d token: %v", i, err)
						return
					}
					for k := run.lastK.Load(); pos.K > k && !run.lastK.CompareAndSwap(k, pos.K); k = run.lastK.Load() {
					}
				}
				run.done.Add(1)
			}
		})
	}
	wg.Wait()
	run.elapsed = time.Since(run.start)
	for _, l := range latency {
		run.latency = append(run.latency, l...)
	}
	if t.Failed() {
		t.FailNow()
	}
}

// benchConverge waits until the owner published and every standby applied
// the run's last write.
func benchConverge(t *testing.T, run *benchRun, owner *Runtime, standbys ...*Runtime) (published, replicated float64) {
	t.Helper()
	k := run.lastK.Load()
	deadline := time.Now().Add(2 * time.Minute)
	for _, r := range append([]*Runtime{owner}, standbys...) {
		for {
			s, err := r.Status(benchNS)
			if err == nil && (r == owner && s.Published >= k || r != owner && s.Applied >= k) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("convergence to %d: %+v %v", k, s, err)
			}
			time.Sleep(time.Millisecond)
		}
		if r == owner {
			published = time.Since(run.start).Seconds()
		}
	}
	if len(standbys) > 0 {
		replicated = time.Since(run.start).Seconds()
	}
	return published, replicated
}

func benchBroker(t *testing.T) NodeOptions {
	t.Helper()
	s, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), SyncAlways: true, NoLog: true, NoSigs: true, Username: "test", Password: "password"})
	testkit.Check(t, err)
	go s.Start()
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
	if !s.ReadyForConnections(5 * time.Second) {
		t.Fatal("broker startup")
	}
	o := DefaultNodeOptions()
	o.Broker.URL, o.Broker.Username, o.Broker.Password = s.ClientURL(), "test", "password"
	return o
}

func benchConfig(node string, replicas []string, stores []jlite.StoreSpec, policy jlite.NamespacePolicy) jlite.Config {
	c := testkit.Config()
	c.NodeID = node
	for _, r := range replicas {
		if !slices.Contains(c.Nodes, r) {
			c.Nodes = append(c.Nodes, r)
		}
	}
	c.Namespaces[0].Replicas = replicas
	c.Namespaces[0].Stores = stores
	c.Namespaces[0].Policy = policy
	return c
}

func benchOpen(t *testing.T, dir string, cfg jlite.Config, o NodeOptions) *Runtime {
	t.Helper()
	r, err := OpenRuntime(dir, cfg, o)
	testkit.Check(t, err)
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	return r
}

// benchCluster opens the owner and the first running replicas, with a
// broker when the namespace replicates.
func benchCluster(t *testing.T, replicas []string, running int, stores []jlite.StoreSpec, policy jlite.NamespacePolicy) (*Runtime, []*Runtime) {
	t.Helper()
	o := DefaultNodeOptions()
	if len(replicas) > 0 {
		o = benchBroker(t)
	}
	owner := benchOpen(t, t.TempDir(), benchConfig("owner", replicas, stores, policy), o)
	var standbys []*Runtime
	for _, node := range replicas[:running] {
		standbys = append(standbys, benchOpen(t, t.TempDir(), benchConfig(node, replicas, stores, policy), o))
	}
	return owner, standbys
}

func benchValue() []byte { return bytes.Repeat([]byte{0x5a}, 256) }

// benchWrite sends one request, retrying it while a standby is not yet able
// to acknowledge it.
func benchWrite(ctx context.Context, r *Runtime, req jlite.WriteRequest, retry bool) (string, error) {
	deadline := time.Now().Add(time.Minute)
	for {
		res, err := r.Write(ctx, req)
		if err == nil || !retry || time.Now().After(deadline) {
			return res.CommitToken, err
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func benchPut(key string, value []byte) jlite.WriteRequest {
	return jlite.WriteRequest{RequestID: key, Namespace: benchNS, Mutations: []jlite.Mutation{{Operation: jlite.Put, Key: key, Value: value}}}
}

// benchWarm writes the warm-up records and waits for every standby.
func benchWarm(t *testing.T, n int, owner *Runtime, standbys []*Runtime, replicated bool) {
	t.Helper()
	value := benchValue()
	warm := &benchRun{}
	benchDrive(t, warm, n, 1, func(i int) (string, error) {
		return benchWrite(t.Context(), owner, benchPut(fmt.Sprint("warm-", i), value), true)
	})
	if replicated {
		benchConverge(t, warm, owner, standbys...)
	}
}

func benchRecords(t *testing.T, replicas []string, running int, policy jlite.NamespacePolicy) benchSample {
	owner, standbys := benchCluster(t, replicas, running, nil, policy)
	benchWarm(t, benchWarmup, owner, standbys, len(replicas) > 0)
	value := benchValue()
	run := &benchRun{}
	benchDrive(t, run, benchRequests, benchCallers, func(i int) (string, error) {
		return benchWrite(t.Context(), owner, benchPut(fmt.Sprint("r", i), value), false)
	})
	s := run.sample()
	if len(replicas) > 0 {
		s.PublishedSeconds, s.ReplicatedSeconds = benchConverge(t, run, owner, standbys...)
	}
	return s
}

// Row 1: one Zova transaction per request, serialized like a single writer.
func benchStandaloneZova(t *testing.T) benchSample {
	db, err := zova.Create(filepath.Join(t.TempDir(), "standalone.zova"))
	testkit.Check(t, err)
	defer db.Close()
	testkit.Check(t, db.Exec("CREATE TABLE records(key TEXT PRIMARY KEY, value BLOB NOT NULL)"))
	var mu sync.Mutex
	value := benchValue()
	put := func(key string) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		if err := db.BeginImmediate(); err != nil {
			return "", err
		}
		if err := engine.ExecuteSQL(db, "INSERT INTO records(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", key, value); err != nil {
			return "", errors.Join(err, db.Rollback())
		}
		return "", db.Commit()
	}
	benchDrive(t, &benchRun{}, benchWarmup, 1, func(i int) (string, error) { return put(fmt.Sprint("warm-", i)) })
	run := &benchRun{}
	benchDrive(t, run, benchRequests, benchCallers, func(i int) (string, error) { return put(fmt.Sprint("r", i)) })
	return run.sample()
}

// Row 8: each transaction writes one record in each of two namespaces
// owned by different nodes; the decision log has three broker replicas. A
// namespace stays held until its participant resolves, and a participant
// votes no while it holds another transaction, so transactions over the same
// namespaces run one at a time: a request lasts from Transact until both
// participants released their holds.
func benchTransactions(t *testing.T) benchSample {
	o, _ := threeBrokers(t)
	replicatedControl(t, o, txConfig("owner"))
	txWorkerOff = false
	a := benchOpen(t, t.TempDir(), txConfig("owner"), o)
	b := benchOpen(t, t.TempDir(), txConfig("other"), o)
	ctx := t.Context()
	testkit.Check(t, a.ProvisionTransactions(ctx))
	value := benchValue()
	var decided []time.Duration
	tx := func(key string) (string, error) {
		req := jlite.TransactionRequest{ID: jlite.NewTransactionID(), Writes: []jlite.TransactionWrite{
			{Namespace: "alpha", Mutations: []jlite.Mutation{{Operation: jlite.Put, Key: key, Value: value}}},
			{Namespace: "beta", Mutations: []jlite.Mutation{{Operation: jlite.Put, Key: key, Value: value}}},
		}}
		start := time.Now()
		res, err := a.Transact(ctx, req)
		decided = append(decided, time.Since(start))
		for err == nil && !res.Complete {
			if res.Decision != txCommit {
				return "", fmt.Errorf("decision %v", res.Decision)
			}
			time.Sleep(time.Millisecond)
			res, err = a.TransactionStatus(ctx, req.ID)
		}
		for _, held := range []struct {
			r  *Runtime
			ns string
		}{{a, "alpha"}, {b, "beta"}} {
			for err == nil && errors.Is(held.r.controller.requireFree(held.ns), engine.ErrTxHeld) {
				time.Sleep(time.Millisecond)
			}
		}
		return "", err
	}
	benchDrive(t, &benchRun{}, 4, 1, func(i int) (string, error) { return tx(fmt.Sprint("warm-", i)) })
	decided = nil
	run := &benchRun{}
	benchDrive(t, run, 64, 1, func(i int) (string, error) { return tx(fmt.Sprint("r", i)) })
	s := run.sample()
	p := testkit.BenchmarkLatency(decided)
	s.Extra = map[string]float64{"DecisionP50MS": p.P50MS, "DecisionP95MS": p.P95MS, "DecisionP99MS": p.P99MS}
	return s
}

// benchStore drives logical requests of one or more writes against a store
// of an owner with one standby.
func benchStore(t *testing.T, stores []jlite.StoreSpec, setup []jlite.Mutation, requests, callers int, writes func(i int) []jlite.WriteRequest) (benchSample, *benchRun) {
	owner, standbys := benchCluster(t, []string{"replica"}, 1, stores, jlite.NamespacePolicy{})
	benchWarm(t, benchWarmup, owner, standbys, true)
	ctx := t.Context()
	if len(setup) > 0 {
		_, err := benchWrite(ctx, owner, jlite.WriteRequest{RequestID: "setup", Namespace: benchNS, Mutations: setup}, false)
		testkit.Check(t, err)
	}
	run := &benchRun{}
	benchDrive(t, run, requests, callers, func(i int) (token string, err error) {
		for _, req := range writes(i) {
			if token, err = benchWrite(ctx, owner, req, false); err != nil {
				return "", err
			}
		}
		return token, nil
	})
	s := run.sample()
	s.PublishedSeconds, s.ReplicatedSeconds = benchConverge(t, run, owner, standbys...)
	return s, run
}

// Row 9: 256 KiB objects, uploaded as chunks and assembled.
func benchObjects(t *testing.T) benchSample {
	const size, requests = 256 << 10, 64
	base := testkit.Pattern(size)
	s, run := benchStore(t, []jlite.StoreSpec{{Role: "object", Name: "default"}}, nil, requests, 4, func(i int) []jlite.WriteRequest {
		data := bytes.Clone(base)
		binary.LittleEndian.PutUint64(data, uint64(i))
		_, reqs, err := jlite.ObjectRequests(benchNS, "", fmt.Sprint("object-", i), data, jlite.DefaultLimits())
		if err != nil {
			panic(err)
		}
		return reqs
	})
	s.Extra = map[string]float64{"MiBPerSecond": float64(requests*size) / (1 << 20) / run.elapsed.Seconds()}
	return s
}

// Row 10: 16 vectors of 128 dimensions per request.
func benchVectors(t *testing.T) benchSample {
	const perRequest, dimensions = 16, 128
	create := []jlite.Mutation{{Operation: jlite.VectorCollectionCreate, Collection: "docs", Dimensions: dimensions, Metric: "l2"}}
	s, run := benchStore(t, []jlite.StoreSpec{{Role: "vector", Name: "default"}}, create, benchRequests, benchCallers, func(i int) []jlite.WriteRequest {
		rng := rand.New(rand.NewPCG(uint64(i), 0))
		req := jlite.WriteRequest{RequestID: fmt.Sprint("vectors-", i), Namespace: benchNS}
		for j := range perRequest {
			v := make([]float32, dimensions)
			for d := range v {
				v[d] = rng.Float32()
			}
			req.Mutations = append(req.Mutations, jlite.Mutation{Operation: jlite.VectorPut, Collection: "docs", Key: fmt.Sprintf("v-%d-%d", i, j), Vector: v})
		}
		return []jlite.WriteRequest{req}
	})
	s.Extra = map[string]float64{"VectorsPerSecond": float64(benchRequests*perRequest) / run.elapsed.Seconds()}
	return s
}

// Row 11: eight nodes and a ring of eight edges per request.
func benchGraph(t *testing.T) benchSample {
	const perRequest = 8
	create := []jlite.Mutation{{Operation: jlite.GraphCreate, Graph: "g"}}
	s, run := benchStore(t, []jlite.StoreSpec{{Role: "graph", Name: "default"}}, create, benchRequests, benchCallers, func(i int) []jlite.WriteRequest {
		req := jlite.WriteRequest{RequestID: fmt.Sprint("graph-", i), Namespace: benchNS}
		node := func(j int) string { return fmt.Sprintf("n-%d-%d", i, j%perRequest) }
		for j := range perRequest {
			req.Mutations = append(req.Mutations, jlite.Mutation{Operation: jlite.GraphNodePut, Graph: "g", Key: node(j), Kind: "k"})
		}
		for j := range perRequest {
			req.Mutations = append(req.Mutations, jlite.Mutation{Operation: jlite.GraphEdgePut, Graph: "g", Key: node(j), EdgeType: "e", To: node(j + 1)})
		}
		return []jlite.WriteRequest{req}
	})
	s.Extra = map[string]float64{"ElementsPerSecond": float64(benchRequests*2*perRequest) / run.elapsed.Seconds()}
	return s
}

// benchDuring runs action once the run has completed at least after
// requests, on its own goroutine; wait blocks until it returned.
func benchDuring(run *benchRun, after int64, action func()) (wait func()) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		for run.done.Load() < after {
			time.Sleep(100 * time.Microsecond)
		}
		action()
	}()
	return func() { <-done }
}

// Row 12: the standby stops after a quarter of the writes and restarts at
// half; RecoverySeconds runs from its restart until it applied every write
// committed before the restart.
func benchStandbyRestart(t *testing.T) benchSample {
	const requests = 4 * benchRequests
	o := benchBroker(t)
	replicas := []string{"replica"}
	owner := benchOpen(t, t.TempDir(), benchConfig("owner", replicas, nil, jlite.NamespacePolicy{}), o)
	dir, cfg := t.TempDir(), benchConfig("replica", replicas, nil, jlite.NamespacePolicy{})
	replica, err := OpenRuntime(dir, cfg, o)
	testkit.Check(t, err)
	t.Cleanup(func() {
		if replica != nil {
			replica.Close()
		}
	})
	benchWarm(t, benchWarmup, owner, []*Runtime{replica}, true)
	value := benchValue()
	run := &benchRun{}
	var stopped, restarted time.Time
	var restartK uint64
	var restartErr error
	stop := benchDuring(run, requests/4, func() {
		stopped = time.Now()
		restartErr = replica.Close()
		replica = nil
	})
	restart := benchDuring(run, requests/2, func() {
		stop()
		restartK = run.lastK.Load()
		restarted = time.Now()
		if restartErr == nil {
			replica, restartErr = OpenRuntime(dir, cfg, o)
		}
	})
	benchDrive(t, run, requests, benchCallers, func(i int) (string, error) {
		return benchWrite(t.Context(), owner, benchPut(fmt.Sprint("r", i), value), false)
	})
	restart()
	testkit.Check(t, restartErr)
	for {
		s, err := replica.Status(benchNS)
		if err == nil && s.Applied >= restartK {
			break
		}
		if time.Since(restarted) > 2*time.Minute {
			t.Fatalf("recovery to %d: %+v %v", restartK, s, err)
		}
		time.Sleep(time.Millisecond)
	}
	recovery := time.Since(restarted)
	s := run.sample()
	s.PublishedSeconds, s.ReplicatedSeconds = benchConverge(t, run, owner, replica)
	s.Extra = map[string]float64{"StandbyDownSeconds": restarted.Sub(stopped).Seconds(), "RecoverySeconds": recovery.Seconds()}
	return s
}

// Row 13: an online backup starts after a quarter of the writes.
func benchBackup(t *testing.T) benchSample {
	const requests = 4 * benchRequests
	owner, standbys := benchCluster(t, []string{"replica"}, 1, nil, jlite.NamespacePolicy{})
	benchWarm(t, benchWarmup, owner, standbys, true)
	destination := filepath.Join(t.TempDir(), "backup.zova")
	value := benchValue()
	run := &benchRun{}
	var took time.Duration
	var during int64
	var backupErr error
	wait := benchDuring(run, requests/4, func() {
		before, start := run.done.Load(), time.Now()
		_, backupErr = owner.Backup(t.Context(), benchNS, destination)
		took, during = time.Since(start), run.done.Load()-before
	})
	benchDrive(t, run, requests, benchCallers, func(i int) (string, error) {
		return benchWrite(t.Context(), owner, benchPut(fmt.Sprint("r", i), value), false)
	})
	wait()
	testkit.Check(t, backupErr)
	s := run.sample()
	s.PublishedSeconds, s.ReplicatedSeconds = benchConverge(t, run, owner, standbys...)
	s.Extra = map[string]float64{"BackupSeconds": took.Seconds(), "WritesDuringBackup": float64(during)}
	return s
}

// Row 14: local reads on the owner and the standby, idle and during writes.
func benchReads(t *testing.T) benchSample {
	const keys, readers, idleReads = 64, 2, 500
	owner, standbys := benchCluster(t, []string{"replica"}, 1, nil, jlite.NamespacePolicy{})
	benchWarm(t, keys, owner, standbys, true)
	targets := map[string]*Runtime{"Owner": owner, "Standby": standbys[0]}
	read := func(r *Runtime, i int) error {
		v, err := r.Get(jlite.ReadRequest{Namespace: benchNS, Key: fmt.Sprint("warm-", i%keys)})
		if err == nil && !v.Found {
			err = errors.New("warm-up record missing")
		}
		return err
	}
	// readAll runs readers on each target until more returns false.
	readAll := func(more func(n int) bool) map[string][]time.Duration {
		var mu sync.Mutex
		out := map[string][]time.Duration{}
		var wg sync.WaitGroup
		for name, r := range targets {
			for c := range readers {
				wg.Go(func() {
					var mine []time.Duration
					for n := 0; more(n); n++ {
						before := time.Now()
						if err := read(r, c+n*readers); err != nil {
							t.Errorf("%s read: %v", name, err)
							return
						}
						mine = append(mine, time.Since(before))
					}
					mu.Lock()
					out[name] = append(out[name], mine...)
					mu.Unlock()
				})
			}
		}
		wg.Wait()
		return out
	}
	idle := readAll(func(n int) bool { return n < idleReads })
	var writing atomic.Bool
	writing.Store(true)
	loaded := make(chan map[string][]time.Duration)
	go func() { loaded <- readAll(func(int) bool { return writing.Load() }) }()
	value := benchValue()
	run := &benchRun{}
	benchDrive(t, run, benchRequests, benchCallers, func(i int) (string, error) {
		return benchWrite(t.Context(), owner, benchPut(fmt.Sprint("r", i), value), false)
	})
	writing.Store(false)
	busy := <-loaded
	if t.Failed() {
		t.FailNow()
	}
	s := run.sample()
	s.PublishedSeconds, s.ReplicatedSeconds = benchConverge(t, run, owner, standbys...)
	s.Extra = map[string]float64{}
	for name := range targets {
		for phase, values := range map[string][]time.Duration{"Idle": idle[name], "Loaded": busy[name]} {
			p := testkit.BenchmarkLatency(values)
			s.Extra[name+phase+"Reads"] = float64(len(values))
			s.Extra[name+phase+"P50MS"], s.Extra[name+phase+"P95MS"], s.Extra[name+phase+"P99MS"] = p.P50MS, p.P95MS, p.P99MS
		}
	}
	return s
}

// Row 15: small object puts from every caller into one object store, or
// spread over four, each store being its own member with its own writer.
func benchMembers(disjoint bool) func(t *testing.T) benchSample {
	return func(t *testing.T) benchSample {
		var stores []jlite.StoreSpec
		for i := range 4 {
			stores = append(stores, jlite.StoreSpec{Role: "object", Name: fmt.Sprint("s", i)})
		}
		owner, _ := benchCluster(t, nil, 0, stores, jlite.NamespacePolicy{})
		value := benchValue()
		put := func(prefix string, i int) (string, error) {
			store := "s0"
			if disjoint {
				store = fmt.Sprint("s", i%4)
			}
			data := bytes.Clone(value)
			binary.LittleEndian.PutUint64(data, uint64(i))
			copy(data[8:], prefix)
			_, reqs, err := jlite.ObjectRequests(benchNS, store, prefix+strconv.Itoa(i), data, jlite.DefaultLimits())
			if err != nil {
				return "", err
			}
			return benchWrite(t.Context(), owner, reqs[0], false)
		}
		benchDrive(t, &benchRun{}, benchWarmup, 4, func(i int) (string, error) { return put("warm-", i) })
		run := &benchRun{}
		benchDrive(t, run, benchRequests, benchCallers, func(i int) (string, error) { return put("r", i) })
		return run.sample()
	}
}

// Row 16: a record, a 256-byte object, a vector and a graph node, either in
// one request that commits all four atomically or in one request each, which
// a caller sends in turn.
func benchSpanning(spanning bool) func(t *testing.T) benchSample {
	return func(t *testing.T) benchSample {
		stores := []jlite.StoreSpec{{Role: "object", Name: "default"}, {Role: "vector", Name: "default"}, {Role: "graph", Name: "default"}}
		create := spanSetup().Mutations
		s, _ := benchStore(t, stores, create, benchRequests, benchCallers, func(i int) []jlite.WriteRequest {
			key, value := fmt.Sprint("r", i), benchValue()
			binary.LittleEndian.PutUint64(value, uint64(i))
			ms := spanWrite(key).Mutations
			ms[0].Value = value
			ms[1].Key, ms[1].Value = jlite.ObjectID(value), value
			if spanning {
				return []jlite.WriteRequest{{RequestID: key, Namespace: benchNS, Mutations: ms}}
			}
			var reqs []jlite.WriteRequest
			for _, m := range ms {
				reqs = append(reqs, jlite.WriteRequest{RequestID: key, Namespace: benchNS, Mutations: []jlite.Mutation{m}})
			}
			return reqs
		})
		return s
	}
}

// Row 17: for ten seconds one caller reads one record of each of two
// namespaces in a snapshot, while writers put records into both main
// databases at a steady rate per namespace, or transactions over both run one
// after another. The caller is one of the owners. RetriesPerCall and Conflicts
// tell how often a write got between a snapshot's two rounds.
func benchSnapshots(rate int, transactions bool) func(t *testing.T) benchSample {
	return func(t *testing.T) benchSample {
		const duration, writers = 10 * time.Second, 8
		o, _ := threeBrokers(t)
		replicatedControl(t, o, txConfig("owner"))
		txWorkerOff = false
		a := benchOpen(t, t.TempDir(), txConfig("owner"), o)
		b := benchOpen(t, t.TempDir(), txConfig("other"), o)
		ctx := t.Context()
		testkit.Check(t, a.ProvisionTransactions(ctx))
		owners := map[string]*Runtime{"alpha": a, "beta": b}
		value := benchValue()
		put := func(ns, key string) error {
			_, err := owners[ns].Write(ctx, jlite.WriteRequest{RequestID: key, Namespace: ns, Mutations: []jlite.Mutation{{Operation: jlite.Put, Key: key, Value: value}}})
			return err
		}
		testkit.Check(t, put("alpha", "read"))
		testkit.Check(t, put("beta", "read"))
		reads := []jlite.ReadRequest{{Namespace: "alpha", Key: "read"}, {Namespace: "beta", Key: "read"}}
		for range benchWarmup {
			_, err := a.ReadSnapshot(ctx, reads)
			testkit.Check(t, err)
		}

		var wg sync.WaitGroup
		var written atomic.Int64
		stop := make(chan struct{})
		for ns := range owners {
			for w := range writers {
				if rate == 0 {
					break
				}
				wg.Go(func() {
					every := time.NewTicker(time.Second * writers / time.Duration(rate))
					defer every.Stop()
					for i := 0; ; i++ {
						select {
						case <-stop:
							return
						case <-every.C:
						}
						if err := put(ns, fmt.Sprintf("w%d-%d", w, i)); err != nil {
							t.Errorf("write to %s: %v", ns, err)
							return
						}
						written.Add(1)
					}
				})
			}
		}
		if transactions {
			wg.Go(func() {
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					m := []jlite.Mutation{{Operation: jlite.Put, Key: fmt.Sprint("t", i), Value: value}}
					res, err := a.Transact(ctx, jlite.TransactionRequest{ID: jlite.NewTransactionID(), Writes: []jlite.TransactionWrite{{Namespace: "alpha", Mutations: m}, {Namespace: "beta", Mutations: m}}})
					// The last transaction may still hold a namespace.
					if errors.Is(err, jlite.ErrTransactionAborted) {
						continue
					}
					if err != nil {
						t.Errorf("transaction: %v", err)
						return
					}
					if res.Decision == txCommit {
						written.Add(1)
					}
				}
			})
		}
		time.Sleep(time.Second)
		run := &benchRun{start: time.Now()}
		before, retries, conflicts := written.Load(), a.metrics.snapshotRetries.Load(), 0
		for time.Since(run.start) < duration {
			start := time.Now()
			_, err := a.ReadSnapshot(ctx, reads)
			if errors.Is(err, jlite.ErrSnapshotConflict) {
				conflicts++
				continue
			}
			testkit.Check(t, err)
			run.latency = append(run.latency, time.Since(start))
		}
		run.elapsed = time.Since(run.start)
		commits := written.Load() - before
		close(stop)
		wg.Wait()
		if len(run.latency) == 0 {
			run.latency = []time.Duration{0}
		}
		s := run.sample()
		s.Extra = map[string]float64{
			"CommitsPerSecond": float64(commits) / run.elapsed.Seconds(),
			"Conflicts":        float64(conflicts),
			"RetriesPerCall":   float64(a.metrics.snapshotRetries.Load()-retries) / float64(len(run.latency)+conflicts),
		}
		return s
	}
}

func TestBenchmarkMatrix(t *testing.T) {
	out := os.Getenv("JLITE_BENCHMARK_OUTPUT")
	if out == "" {
		t.Skip("opt-in benchmark matrix")
	}
	selected := map[int]bool{}
	for _, f := range strings.Split(os.Getenv("JLITE_BENCHMARK_ROWS"), ",") {
		if n, err := strconv.Atoi(strings.TrimSpace(f)); err == nil {
			selected[n] = true
		}
	}
	replicated := func(w string) jlite.NamespacePolicy { return jlite.NamespacePolicy{Write: w, RequiredStandbys: 1} }
	rows := []struct {
		row  int
		name string
		run  func(t *testing.T) benchSample
	}{
		{1, "standalone-zova", benchStandaloneZova},
		{2, "local-namespace", func(t *testing.T) benchSample { return benchRecords(t, nil, 0, jlite.NamespacePolicy{}) }},
		{3, "replicating-owner", func(t *testing.T) benchSample {
			return benchRecords(t, []string{"replica"}, 0, jlite.NamespacePolicy{})
		}},
		{4, "one-standby", func(t *testing.T) benchSample {
			return benchRecords(t, []string{"replica"}, 1, jlite.NamespacePolicy{})
		}},
		{5, "three-standbys", func(t *testing.T) benchSample {
			return benchRecords(t, []string{"replica1", "replica2", "replica3"}, 3, jlite.NamespacePolicy{})
		}},
		{6, "sync-received", func(t *testing.T) benchSample {
			return benchRecords(t, []string{"replica"}, 1, replicated("replicated"))
		}},
		{7, "sync-applied", func(t *testing.T) benchSample { return benchRecords(t, []string{"replica"}, 1, replicated("applied")) }},
		{8, "cross-namespace-transactions", benchTransactions},
		{9, "objects", benchObjects},
		{10, "vectors", benchVectors},
		{11, "graph", benchGraph},
		{12, "standby-restart-under-writes", benchStandbyRestart},
		{13, "backup-under-writes", benchBackup},
		{14, "reads-under-writes", benchReads},
		{15, "same-member", benchMembers(false)},
		{15, "disjoint-members", benchMembers(true)},
		{16, "spanning-writes", benchSpanning(true)},
		{16, "separate-writes", benchSpanning(false)},
		{17, "snapshots-idle", benchSnapshots(0, false)},
		{17, "snapshots-10-writes", benchSnapshots(10, false)},
		{17, "snapshots-50-writes", benchSnapshots(50, false)},
		{17, "snapshots-200-writes", benchSnapshots(200, false)},
		{17, "snapshots-1000-writes", benchSnapshots(1000, false)},
		{17, "snapshots-transactions", benchSnapshots(0, true)},
	}
	var results []benchSample
	started := time.Now()
	for _, row := range rows {
		if len(selected) > 0 && !selected[row.row] {
			continue
		}
		for rep := range benchReps {
			t.Run(fmt.Sprintf("%02d-%s-%d", row.row, row.name, rep), func(t *testing.T) {
				s := row.run(t)
				s.Row, s.Case, s.Repetition, s.Callers = row.row, row.name, rep, benchCallers
				switch row.row {
				case 8, 17:
					s.Callers = 1
				case 9:
					s.Callers = 4
				}
				results = append(results, s)
				t.Logf("progress: row %d %s rep %d: %.0f req/s p50 %.2f ms p99 %.2f ms published %.2fs replicated %.2fs %v elapsed %.0fs",
					s.Row, s.Case, rep, s.RequestsPerSecond, s.Latency.P50MS, s.Latency.P99MS, s.PublishedSeconds, s.ReplicatedSeconds, s.Extra, time.Since(started).Seconds())
			})
		}
	}
	data, err := json.MarshalIndent(results, "", "  ")
	testkit.Check(t, err)
	testkit.Check(t, os.WriteFile(out, append(data, '\n'), 0o600))
}
