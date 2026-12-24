package cluster

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/transfer"
)

// Replication subjects are account scoped. Bind the whole account to one
// immutable seed (including the owners), regardless of who connects first.
func clusterSeed(cfg jlite.Config) string {
	cfg.NodeID = ""
	// Tracking and Restore are local to each owner and may change between opens.
	cfg.Namespaces = slices.Clone(cfg.Namespaces)
	for i := range cfg.Namespaces {
		cfg.Namespaces[i].Tracking, cfg.Namespaces[i].Restore = nil, ""
	}
	data, _ := json.Marshal(cfg)
	return fmt.Sprintf("%s:%x", cfg.ClusterID, sha256.Sum256(data))
}

// Called inside the controller plan transaction. A managed directory must
// never silently revert to file authority, even when the broker is down.
func (c *controller) bindCluster(cfg jlite.Config) (err error) {
	if cfg.ClusterID != "" {
		if err = engine.ExecuteSQL(c.db, "INSERT OR IGNORE INTO cluster_identity VALUES(1,?,?,'')", clusterSeed(cfg), rand.Text()); err != nil {
			return err
		}
	}
	s, err := engine.PrepareSQL(c.db, "SELECT cluster,identity,created FROM cluster_identity")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil {
		return err
	}
	if step == zova.StepDone && cfg.ClusterID == "" {
		return nil
	}
	if step != zova.StepRow || cfg.ClusterID == "" {
		return jlite.ErrIdentityMismatch
	}
	seed, ok, err := s.ColumnText(0)
	if err != nil || !ok || seed != clusterSeed(cfg) {
		return errors.Join(jlite.ErrIdentityMismatch, err)
	}
	c.identity, ok, err = s.ColumnText(1)
	if err != nil || !ok || !jlite.ValidID(c.identity) {
		return errors.Join(jlite.ErrIdentityMismatch, err)
	}
	c.streamCreated, ok, err = s.ColumnText(2)
	if !ok {
		return errors.Join(jlite.ErrIdentityMismatch, err)
	}
	return err
}

var controlName = fmt.Sprintf("JLITEV%d_CONTROL", jlite.ProtocolVersion)

var controlPrefix = fmt.Sprintf("jlite.v%d.control.", jlite.ProtocolVersion)

type cluster struct {
	mu sync.Mutex
	nc *nats.Conn
	js jetstream.JetStream
}

// Each reconnect rechecks the stream incarnation. Never reconstruct a lost
// coordination stream from cached assignments.
func (r *Runtime) controlBroker(ctx context.Context) (jetstream.JetStream, error) {
	m := r.cluster
	m.mu.Lock()
	defer m.mu.Unlock()
	select {
	case <-r.stop:
		return nil, jlite.ErrNodeClosed
	default:
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.nc == nil || m.nc.IsClosed() {
		nc, js, err := transfer.ConnectBroker(r.options.Broker, "_JLITE_REPLY."+r.cfg.NodeID+"."+controlName)
		if err != nil {
			return nil, err
		}
		m.nc, m.js = nc, js
	}
	return m.js, nil
}

// controlConfig is the control stream of the cluster seed; replicas 0 takes
// the broker's default.
func controlConfig(seed string, replicas int) jetstream.StreamConfig {
	return jetstream.StreamConfig{Name: controlName, Description: seed, Subjects: []string{controlPrefix + ">"}, Storage: jetstream.FileStorage,
		Replicas: replicas, MaxMsgsPerSubject: 1, DenyDelete: true, DenyPurge: true, RePublish: transfer.Republish(placementSubject("*"))}
}

// ProvisionControl creates the control stream of cfg's managed cluster with
// three replicas, which switchover, promotion and transactions require. Run
// it once against a JetStream cluster of at least three servers before the
// first node starts; otherwise that node creates a single-replica stream.
// Repeating it with the same configuration succeeds.
func ProvisionControl(ctx context.Context, cfg jlite.Config, broker jlite.ConnectionOptions) error {
	if cfg.ClusterID == "" {
		return fmt.Errorf("%w: only a managed cluster has a control stream", jlite.ErrInvalidConfig)
	}
	nc, js, err := transfer.ConnectBroker(broker, "_JLITE_REPLY.control")
	if err != nil {
		return err
	}
	defer nc.Close()
	_, err = js.CreateStream(ctx, controlConfig(clusterSeed(cfg.Normalized()), 3))
	return err
}

func (r *Runtime) control(ctx context.Context, initial bool) (jetstream.Stream, error) {
	js, err := r.controlBroker(ctx)
	if err != nil {
		return nil, err
	}
	s, err := js.Stream(ctx, controlName)
	seed := clusterSeed(r.cfg)
	if errors.Is(err, jetstream.ErrStreamNotFound) && initial && r.controller.streamCreated == "" {
		replicas := 0
		if r.server != nil {
			replicas = r.server.replicas
		}
		s, err = js.CreateStream(ctx, controlConfig(seed, replicas))
	}
	if err != nil {
		return nil, err
	}
	info := s.CachedInfo()
	c := info.Config
	if c.Description != seed {
		return nil, jlite.ErrIdentityMismatch
	}
	if len(c.Subjects) != 1 || c.Subjects[0] != controlPrefix+">" || c.Storage != jetstream.FileStorage ||
		c.Retention != jetstream.LimitsPolicy || c.MaxMsgsPerSubject != 1 || c.MaxAge != 0 || c.MaxMsgs > 0 || c.MaxBytes > 0 ||
		c.Discard != jetstream.DiscardOld || c.NoAck || !c.DenyDelete || !c.DenyPurge || c.Mirror != nil ||
		len(c.Sources) != 0 || c.SubjectTransform != nil || c.AllowMsgTTL || c.AllowRollup || c.Sealed || c.AllowDirect ||
		c.RePublish == nil || *c.RePublish != *transfer.Republish(placementSubject("*")) {
		return nil, jlite.ErrStreamPolicy
	}
	created := info.Created.UTC().Format(time.RFC3339Nano)
	if initial && r.controller.streamCreated == "" {
		if err = engine.ExecuteSQL(r.controller.db, "UPDATE cluster_identity SET created=? WHERE singleton=1", created); err != nil {
			return nil, err
		}
		r.controller.streamCreated = created
	}
	if created != r.controller.streamCreated {
		return nil, jlite.ErrStreamIdentity
	}
	return s, nil
}

// subscribeControl fires b on each notification on the current control
// connection. The subscription ends with that connection.
func (r *Runtime) subscribeControl(ctx context.Context, subject string, b *engine.Broadcast) (*nats.Subscription, error) {
	// The flush below requires a deadline, which a worker's context lacks.
	ctx, cancel := context.WithTimeout(ctx, r.options.Broker.RequestTimeout)
	defer cancel()
	if _, err := r.controlBroker(ctx); err != nil {
		return nil, err
	}
	m := r.cluster
	m.mu.Lock()
	nc := m.nc
	m.mu.Unlock()
	sub, err := nc.Subscribe(subject, func(*nats.Msg) { b.Fire() })
	if err != nil {
		return nil, err
	}
	if err = nc.FlushWithContext(ctx); err != nil {
		return nil, errors.Join(err, sub.Unsubscribe())
	}
	return sub, nil
}

func (r *Runtime) publishControl(ctx context.Context, subject string, data []byte, expected uint64) error {
	js, err := r.controlBroker(ctx)
	if err != nil {
		return err
	}
	_, err = js.Publish(ctx, subject, data, jetstream.WithExpectStream(controlName), jetstream.WithExpectLastSequencePerSubject(expected), jetstream.WithRetryAttempts(0))
	return err
}

func (r *Runtime) register(ctx context.Context) error {
	s, err := r.control(ctx, true)
	if err != nil {
		return err
	}
	subject := controlPrefix + "node." + r.cfg.NodeID
	msg, err := s.GetLastMsgForSubject(ctx, subject)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		send := r.publishControl(ctx, subject, []byte(r.controller.identity), 0)
		msg, err = s.GetLastMsgForSubject(ctx, subject)
		if err != nil {
			return errors.Join(send, err)
		}
	}
	if err != nil {
		return err
	}
	if msg.Subject != subject || msg.Sequence == 0 || msg.Sequence >= jlite.MaxSequence || string(msg.Data) != r.controller.identity {
		return jlite.ErrIdentityMismatch
	}
	r.controller.registrationEpoch = msg.Sequence
	return nil
}
