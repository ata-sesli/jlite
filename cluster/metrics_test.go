package cluster

import (
	"bytes"
	"context"
	"regexp"
	"strings"
	"testing"
	"time"

	"jlite"
	"jlite/internal/testkit"
)

func TestMetrics(t *testing.T) {
	_, open := recoveryCluster(t)
	owner := open("owner")
	replica := open("replica")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	awaitReplication(t, replica, func(s jlite.NodeStatus) bool { return s.Ready })
	var last jlite.WriteResult
	for i := range 3 {
		req := testkit.Write()
		req.RequestID = "metrics-" + string(rune('a'+i))
		var err error
		last, err = owner.Write(ctx, req)
		testkit.Check(t, err)
	}
	// A retry is answered from the request ledger.
	retry := testkit.Write()
	retry.RequestID = "metrics-a"
	_, err := owner.Write(ctx, retry)
	testkit.Check(t, err)
	testkit.Check(t, replica.WaitApplied(ctx, testkit.Write().Namespace, last.CommitToken))

	var m jlite.Metrics
	for {
		m, err = owner.Metrics()
		testkit.Check(t, err)
		if len(m.Namespaces) == 1 && len(m.Namespaces[0].Standbys) == 1 && m.Namespaces[0].Standbys[0].AppliedLag == 0 && m.Namespaces[0].PublicationLag == 0 {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("owner lag: %+v", m)
		}
		time.Sleep(25 * time.Millisecond)
	}
	w := m.Writes
	if m.NodeID != "owner" || m.OpenSeconds <= 0 || w.Succeeded != 4 || w.Failed != 0 || w.Replayed != 1 || w.Latency.Count != 4 || w.Latency.MaxSeconds <= 0 {
		t.Fatalf("owner writes: %+v", m)
	}
	ns := m.Namespaces[0]
	if ns.Role != "owner" || !ns.Ready || ns.OwnershipEpoch == 0 || ns.DiskBytes == 0 || ns.Standbys[0].NodeID != "replica" || ns.Standbys[0].ReceivedLag != 0 {
		t.Fatalf("owner namespace: %+v", ns)
	}

	r, err := replica.Metrics()
	testkit.Check(t, err)
	if b := r.Bootstrap; b.Completed != 1 || b.Rebootstraps != 0 || b.VerificationFailures != 0 || b.Bytes == 0 || b.Duration.Count != 1 {
		t.Fatalf("replica bootstrap: %+v", r)
	}
	if r.CatchUp.Count != 1 || len(r.Namespaces) != 1 || r.Namespaces[0].Role != "standby" || r.Writes.Succeeded != 0 {
		t.Fatalf("replica: %+v", r)
	}

	// The replica forwards writes to the owner.
	req := testkit.Write()
	req.RequestID = "metrics-forwarded"
	_, err = replica.Write(ctx, req)
	testkit.Check(t, err)
	if r, err = replica.Metrics(); err != nil || r.Writes.Forwarded != 1 || r.Writes.Succeeded != 0 {
		t.Fatalf("forwarded: %+v %v", r.Writes, err)
	}

	var out bytes.Buffer
	testkit.Check(t, m.WritePrometheus(&out))
	sample := regexp.MustCompile(`^[a-z_]+\{node="owner"(,[a-z]+="[^"]*")*\} [0-9.e+-]+$`)
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		if !strings.HasPrefix(line, "# HELP ") && !strings.HasPrefix(line, "# TYPE ") && !sample.MatchString(line) {
			t.Fatalf("bad exposition line %q", line)
		}
	}
	for _, want := range []string{
		`jlite_writes_total{node="owner",result="succeeded"} 4`,
		`jlite_write_replays_total{node="owner"} 1`,
		`jlite_write_seconds_count{node="owner"} 4`,
		`jlite_reads_total{node="owner",target="standby"} 0`,
		`jlite_read_fallbacks_total{node="owner"} 0`,
		`jlite_snapshot_reads_total{node="owner",result="succeeded"} 0`,
		`jlite_snapshot_read_retries_total{node="owner"} 0`,
		`jlite_standby_applied_lag{node="owner",namespace="project:alpha",role="owner",standby="replica"} 0`,
		`# TYPE jlite_write_seconds summary`,
	} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("exposition lacks %q:\n%s", want, out.String())
		}
	}
}
