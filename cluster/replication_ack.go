package cluster

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/transfer"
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

func registration(node string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(node))) }

func (l *replicationLink) openAcks(ctx context.Context) (jetstream.Stream, error) {
	name, subject := l.base.AckStream(), l.base.AckSubject("*")
	s, err := l.js.Stream(ctx, name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		s, err = l.js.CreateStream(ctx, jetstream.StreamConfig{Name: name, Subjects: []string{subject}, Storage: jetstream.FileStorage, Replicas: l.base.StreamReplicas(), MaxMsgsPerSubject: 1, MaxBytes: 1 << 20, MaxMsgSize: 2048, RePublish: transfer.Republish(subject)})
	}
	if err != nil {
		return nil, err
	}
	c := s.CachedInfo().Config
	if l.base.Grant != nil && c.Replicas != 3 {
		return nil, jlite.ErrStreamPolicy
	}
	if len(c.Subjects) != 1 || c.Subjects[0] != subject || c.Storage != jetstream.FileStorage || c.MaxMsgsPerSubject != 1 || c.Discard != jetstream.DiscardOld || c.MaxBytes <= 0 || c.MaxBytes > 1<<20 || c.MaxMsgSize != 2048 || c.NoAck || c.Mirror != nil || len(c.Sources) != 0 || c.SubjectTransform != nil || c.RePublish == nil || *c.RePublish != *transfer.Republish(subject) {
		return nil, jlite.ErrStreamPolicy
	}
	return s, nil
}

func (l *replicationLink) report(ctx context.Context) error {
	p, err := l.standby.Positions()
	if err != nil {
		return err
	}
	if p.Received.HistoryID != l.base.History || p.Applied.HistoryID != l.base.History {
		return jlite.ErrIdentityMismatch
	}
	a := standbyAck{Identity: l.ctl.identity, Revision: l.revision, Node: l.cfg.NodeID, History: l.base.History, Database: l.binding.Database, Created: l.binding.Created, Epoch: l.base.Epoch, Received: p.Received.K, Applied: p.Applied.K}
	if a == l.reported && time.Since(l.lastReport) < 5*time.Second {
		return nil
	}
	if err = l.sendAck(ctx, l.base, a); err != nil {
		return err
	}
	l.reported, l.lastReport = a, time.Now()
	return nil
}

// sendAck publishes a to the acknowledgement stream of id. A standby's step
// may last minutes, and a publish gets no reply when the server leading the
// stream goes away, so one request timeout bounds it. The next report
// replaces a lost one.
func (l *replicationLink) sendAck(ctx context.Context, id transfer.ID, a standbyAck) error {
	data, err := json.Marshal(a)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, l.broker.RequestTimeout)
	defer cancel()
	_, err = l.js.Publish(ctx, id.AckSubject(a.Node), data, jetstream.WithExpectStream(id.AckStream()), jetstream.WithRetryAttempts(0))
	return err
}

func (l *replicationLink) acceptAck(w *engine.Writer, node string, a standbyAck) error {
	if a.Revision != l.revision || !slices.Contains(l.replicas, node) || node != a.Node || a.History != l.base.History || a.Created != l.binding.Created || a.Database != l.binding.Database || a.Epoch != l.base.Epoch || a.Applied > a.Received || a.Received > l.number {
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
		if err := engine.ExecuteSQL(l.ctl.db, "INSERT OR IGNORE INTO standby_progress VALUES(?,?,?,0,0)", l.base.Namespace, node, a.History); err != nil {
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
 WHERE history=excluded.history AND received<=excluded.received AND applied<=excluded.applied`, l.base.Namespace, node, a.History, int64(a.Received), int64(a.Applied)); err != nil {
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
		subject := l.base.AckSubject(node)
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
	id.History = b.History
	a := standbyAck{Identity: l.ctl.identity, Revision: l.revision, Node: l.cfg.NodeID, History: b.History, Database: b.Database, Created: b.Created, Epoch: id.Epoch, Repair: true, Cut: b.Cut}
	return l.sendAck(ctx, id, a)
}

// Only an explicit assignment change retires a removed node. Never
// infer removal from silence. The active export still pins its suffix.
func (l *replicationLink) retireRemoved(w *engine.Writer) (err error) {
	s, err := engine.PrepareSQL(l.ctl.db, "SELECT node FROM standby_progress WHERE namespace=?", l.base.Namespace)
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
		if err = engine.ExecuteSQL(l.ctl.db, "DELETE FROM standby_progress WHERE namespace=? AND node=?", l.base.Namespace, node); err != nil {
			return err
		}
	}
	return nil
}
