package cluster

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
)

// The broker ACL grants each standby only its own subject. A transport
// publish acknowledgement never enters the native retention calculation.
type standbyAck struct {
	Identity                         string `json:",omitempty"`
	Revision                         uint64 `json:",omitempty"`
	Repair                           bool
	Cut                              uint64
	Node, History, Database, Created string
	Epoch, Received, Applied         uint64
}

func (id transferID) ackSubject(node string) string {
	return fmt.Sprintf("jlite.v%d.ack.%s.%s.%s", jlite.ProtocolVersion, id.namespace, id.history, node)
}

func (id transferID) ackStream() string {
	return fmt.Sprintf("JLITEV%d_ACK_%x", jlite.ProtocolVersion, sha256.Sum256([]byte(id.ackSubject("*"))))
}

func registration(node string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(node))) }

// Replication streams republish the headers of every stored message under
// this prefix. The owner and standbys wake on it instead of polling.
func notifySubject(subject string) string { return "_JLITE_NOTIFY." + subject }

// A wildcard source keeps its token: the acknowledging node.
func republish(subject string) *jetstream.RePublish {
	destination := notifySubject(strings.Replace(subject, "*", "{{wildcard(1)}}", 1))
	return &jetstream.RePublish{Source: subject, Destination: destination, HeadersOnly: true}
}

func (l *replicationLink) openAcks(ctx context.Context) (jetstream.Stream, error) {
	name, subject := l.base.ackStream(), l.base.ackSubject("*")
	s, err := l.js.Stream(ctx, name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		s, err = l.js.CreateStream(ctx, jetstream.StreamConfig{Name: name, Subjects: []string{subject}, Storage: jetstream.FileStorage, Replicas: l.base.streamReplicas(), MaxMsgsPerSubject: 1, MaxBytes: 1 << 20, MaxMsgSize: 2048, RePublish: republish(subject)})
	}
	if err != nil {
		return nil, err
	}
	c := s.CachedInfo().Config
	if l.base.grant != nil && c.Replicas != 3 {
		return nil, jlite.ErrStreamPolicy
	}
	if len(c.Subjects) != 1 || c.Subjects[0] != subject || c.Storage != jetstream.FileStorage || c.MaxMsgsPerSubject != 1 || c.Discard != jetstream.DiscardOld || c.MaxBytes <= 0 || c.MaxBytes > 1<<20 || c.MaxMsgSize != 2048 || c.NoAck || c.Mirror != nil || len(c.Sources) != 0 || c.SubjectTransform != nil || c.RePublish == nil || *c.RePublish != *republish(subject) {
		return nil, jlite.ErrStreamPolicy
	}
	return s, nil
}

func (l *replicationLink) report(ctx context.Context) error {
	p, err := l.standby.Positions()
	if err != nil {
		return err
	}
	if p.Received.HistoryID != l.base.history || p.Applied.HistoryID != l.base.history {
		return jlite.ErrIdentityMismatch
	}
	a := standbyAck{Identity: l.ctl.identity, Revision: l.revision, Node: l.cfg.NodeID, History: l.base.history, Database: l.binding.Database, Created: l.binding.Created, Epoch: l.base.epoch, Received: p.Received.K, Applied: p.Applied.K}
	if a == l.reported && time.Since(l.lastReport) < 5*time.Second {
		return nil
	}
	data, err := json.Marshal(a)
	if err != nil {
		return err
	}
	if _, err = l.js.Publish(ctx, l.base.ackSubject(a.Node), data, jetstream.WithExpectStream(l.base.ackStream()), jetstream.WithRetryAttempts(0)); err != nil {
		return err
	}
	l.reported, l.lastReport = a, time.Now()
	return nil
}

func (l *replicationLink) acceptAck(w *engine.Writer, node string, a standbyAck) error {
	if a.Revision != l.revision || !slices.Contains(l.replicas, node) || node != a.Node || a.History != l.base.history || a.Created != l.binding.Created || a.Database != l.binding.Database || a.Epoch != l.base.epoch || a.Applied > a.Received || a.Received > l.number {
		return jlite.ErrIdentityMismatch
	}
	if a.Repair {
		if a.Cut == l.binding.Cut {
			l.refreshRequested = true
		}
		return nil
	}
	if a.Received < l.binding.Cut {
		return nil
	}
	prev, ok := l.acks[node]
	if ok && (a == prev || a.Received < prev.Received || a.Applied < prev.Applied) {
		return nil
	}
	// Journal the registration before native retention can start. A crash
	// between Acknowledge and the progress update must leave a removal key.
	if !ok && l.revision != 0 {
		if err := engine.ExecuteSQL(l.ctl.db, "INSERT OR IGNORE INTO standby_progress VALUES(?,?,?,0,0)", l.base.namespace, node, a.History); err != nil {
			return err
		}
	}
	err := w.Locked(func(db *zova.DB) error {
		return db.Acknowledge(registration(node), zova.ReplicationPosition{HistoryID: a.History, K: a.Received}, zova.ReplicationPosition{HistoryID: a.History, K: a.Applied})
	})
	if err != nil {
		return err
	}
	if err = engine.ExecuteSQL(l.ctl.db, `INSERT INTO standby_progress VALUES(?,?,?,?,?)
 ON CONFLICT(namespace,node) DO UPDATE SET history=excluded.history,received=excluded.received,applied=excluded.applied
 WHERE history=excluded.history AND received<=excluded.received AND applied<=excluded.applied`, l.base.namespace, node, a.History, int64(a.Received), int64(a.Applied)); err != nil {
		return err
	}
	l.acks[node] = a
	return nil
}

// collect reads the standbys' acknowledgements after a notification, and
// at least once a second because core delivery may drop one.
func (l *replicationLink) collect(ctx context.Context, w *engine.Writer) (err error) {
	if !l.acksDue.Swap(false) && time.Since(l.lastCollect) < time.Second {
		return nil
	}
	defer func() {
		if err != nil {
			l.acksDue.Store(true)
		}
	}()
	l.lastCollect = time.Now()
	s, err := l.openAcks(ctx)
	if err != nil {
		return err
	}
	for _, node := range l.replicas {
		subject := l.base.ackSubject(node)
		m, err := s.GetLastMsgForSubject(ctx, subject)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		var a standbyAck
		if m.Subject != subject || json.Unmarshal(m.Data, &a) != nil {
			continue
		}
		if l.revision != 0 && a.Revision == l.revision && (l.acks[node].Identity != a.Identity || a.Identity == "") {
			control, err := l.js.Stream(ctx, controlName)
			if err != nil {
				return err
			}
			identity, err := registeredStandby(ctx, control, node)
			if err != nil || identity != a.Identity {
				continue
			}
		}
		if err = l.acceptAck(w, node, a); err != nil && !errors.Is(err, jlite.ErrIdentityMismatch) {
			return err
		}
	}
	return nil
}

// A corrupt transfer requests a new cut without asserting native receipt.
func (l *replicationLink) requestRefresh(ctx context.Context, b replicationBinding) error {
	id := l.base
	id.history = b.History
	a := standbyAck{Identity: l.ctl.identity, Revision: l.revision, Node: l.cfg.NodeID, History: b.History, Database: b.Database, Created: b.Created, Epoch: id.epoch, Repair: true, Cut: b.Cut}
	data, err := json.Marshal(a)
	if err != nil {
		return err
	}
	_, err = l.js.Publish(ctx, id.ackSubject(a.Node), data, jetstream.WithExpectStream(id.ackStream()), jetstream.WithRetryAttempts(0))
	return err
}

// Only an explicit assignment change retires a removed node. Never
// infer removal from silence. The active export still pins its suffix.
func (l *replicationLink) retireRemoved(w *engine.Writer) (err error) {
	s, err := engine.PrepareSQL(l.ctl.db, "SELECT node FROM standby_progress WHERE namespace=?", l.base.namespace)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	var removed []string
	for {
		step, err := s.Step()
		if err != nil {
			return err
		}
		if step == zova.StepDone {
			break
		}
		node, ok, err := s.ColumnText(0)
		if err != nil || !ok {
			return errors.Join(err, jlite.ErrIdentityMismatch)
		}
		if !slices.Contains(l.replicas, node) {
			removed = append(removed, node)
		}
	}
	for _, node := range removed {
		if err = w.Locked(func(db *zova.DB) error { return db.ForgetStandby(registration(node)) }); err != nil {
			return err
		}
		if err = engine.ExecuteSQL(l.ctl.db, "DELETE FROM standby_progress WHERE namespace=? AND node=?", l.base.namespace, node); err != nil {
			return err
		}
	}
	return nil
}
