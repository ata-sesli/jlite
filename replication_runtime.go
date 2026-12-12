package jlite

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	bootstrapLimit = 256 << 20
	envelopeLimit  = 64 << 20
	streamLimit    = 1 << 30
)

// One static history per namespace. The bootstrap stream advertises the exact
// export and envelope stream incarnation. Only the owner may provision it.
type replicationBinding struct {
	Namespace, Owner, Database, History, Created string
	Cut                                          uint64
}

type replicationLink struct {
	cfg            Config
	broker         ConnectionOptions
	ctl            *controller
	base           transferID
	binding        replicationBinding
	pending        string
	cursor, number uint64
	producer       *nativeProducer
	standby        *zova.Standby
	reader         *zova.DB
	nc             *nats.Conn
	js             jetstream.JetStream
	cancel         context.CancelFunc
	done, changed  chan struct{}
}

func (l *replicationLink) close() (err error) {
	if l.nc != nil {
		l.nc.Close()
	}
	if l.producer != nil {
		err = l.producer.close()
	}
	if l.reader != nil {
		err = errors.Join(err, l.reader.Close())
	}
	if l.standby != nil {
		err = errors.Join(err, l.standby.Close())
	}
	return err
}

func (l *replicationLink) connect() error {
	if l.nc != nil {
		l.nc.Close()
	}
	var err error
	l.nc, l.js, err = l.base.connect(l.cfg, l.broker)
	return err
}

func (l *replicationLink) load() (found bool, err error) {
	s, err := prepareSQL(l.ctl.db, "SELECT binding,cursor,received,pending_export FROM replication_work WHERE namespace=?", l.base.namespace)
	if err != nil {
		return false, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil || step == zova.StepDone {
		return false, err
	}
	data, ok, err := s.ColumnText(0)
	if err != nil || !ok {
		return false, errors.Join(ErrIdentityMismatch, err)
	}
	if err = json.Unmarshal([]byte(data), &l.binding); err != nil {
		return false, err
	}
	cursor, err := s.ColumnInt64(1)
	if err != nil {
		return false, err
	}
	number, err := s.ColumnInt64(2)
	if err != nil {
		return false, err
	}
	l.pending, ok, err = s.ColumnText(3)
	if err != nil || !ok || l.pending != "" && (!strings.HasPrefix(l.pending, ".export-") || filepath.Base(l.pending) != l.pending) {
		return false, errors.Join(ErrIdentityMismatch, err)
	}
	l.cursor, l.number = uint64(cursor), uint64(number)
	return true, l.setBase()
}

func (l *replicationLink) setBase() error {
	b := l.binding
	if b.Namespace != l.base.namespace || b.Owner != l.base.owner || !validID(b.History) || b.Database == "" || b.Created == "" || b.Cut >= maxSequence {
		return ErrIdentityMismatch
	}
	l.base.history, l.base.number = b.History, b.Cut
	return nil
}

func (l *replicationLink) save() error {
	data, err := json.Marshal(l.binding)
	if err != nil {
		return err
	}
	l.number = l.base.number
	return executeSQL(l.ctl.db, "INSERT INTO replication_work VALUES(?,?,0,?,?)", l.base.namespace, string(data), int64(l.number), l.pending)
}

func (r *Runtime) openReplicated(path string, a Assignment) (*Node, error) {
	l := &replicationLink{
		cfg: r.cfg, broker: r.options.Broker, ctl: r.controller,
		base: transferID{namespace: a.Namespace, owner: a.Owner, history: "initial", epoch: OwnershipEpoch, bootstrap: true},
		done: make(chan struct{}), changed: make(chan struct{}),
	}
	n := &Node{link: l, status: NodeStatus{NodeID: r.cfg.NodeID, Namespace: a.Namespace, Role: "standby"}}
	found, err := l.load()
	if err != nil {
		return nil, err
	}
	if err = l.connect(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if a.Owner == r.cfg.NodeID {
		n.status.Role = "owner"
		if found {
			_, err = os.Stat(path)
		}
		if err == nil {
			n.writer, err = openWriter(path, a.Namespace, r.cfg, r.options.Writer, true)
		}
		if err == nil {
			err = l.openSource(ctx, n.writer, path, found)
		}
		n.status.Published = l.number
	} else {
		err = l.openStandby(ctx, path, found)
		if err == nil {
			var p zova.StandbyPositions
			p, err = l.standby.Positions()
			n.status.Received, n.status.Applied = p.Received.K, p.Applied.K
		}
	}
	if err != nil {
		err = errors.Join(err, l.close())
		if n.writer != nil {
			err = errors.Join(err, n.writer.Close())
		}
		return nil, err
	}
	n.status.HistoryID = l.base.history
	worker, stop := context.WithCancel(context.Background())
	l.cancel = stop
	go n.replicate(worker)
	return n, nil
}

func (l *replicationLink) envelopes() transferID {
	id := l.base
	id.bootstrap = false
	id.number = l.number + 1
	return id
}

func (l *replicationLink) provision(ctx context.Context, id transferID, description string) (jetstream.Stream, error) {
	stream, err := l.js.Stream(ctx, id.streamName())
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		stream, err = l.js.CreateStream(ctx, jetstream.StreamConfig{Name: id.streamName(), Subjects: []string{id.subject()}, Description: description, Storage: jetstream.FileStorage, MaxBytes: streamLimit, Discard: jetstream.DiscardNew, MaxMsgSize: transferChunk + 4096})
	}
	if err != nil {
		return nil, err
	}
	if stream.CachedInfo().Config.Description != description {
		return nil, ErrStreamIdentity
	}
	return id.envelopeStream(ctx, l.js)
}

func (l *replicationLink) openSource(ctx context.Context, w *Writer, path string, found bool) error {
	state, err := w.State()
	if err != nil {
		return err
	}
	if found {
		status, err := w.db.ReplicationStatus()
		if err != nil {
			return err
		}
		if !status.Enabled || status.Invalidated || status.HistoryID != l.base.history || state.DatabaseID != l.binding.Database {
			return ErrIdentityMismatch
		}
	}
	l.producer, err = startNativeProducer(w.db, path)
	if err != nil {
		return err
	}
	if !found {
		// Until the controller records this cut, no transport data may be published.
		tmp, err := os.MkdirTemp(filepath.Dir(path), ".export-")
		if err != nil {
			return err
		}
		keep := false
		defer func() {
			if !keep {
				_ = os.RemoveAll(tmp)
			}
		}()
		cut, err := w.db.ExportBootstrap(filepath.Join(tmp, "data"), "jlite-bootstrap")
		if err != nil {
			return err
		}
		l.base.history, l.base.number = cut.HistoryID, cut.K
		stream, err := l.provision(ctx, l.envelopes(), "")
		if err != nil {
			return err
		}
		if stream.CachedInfo().State.LastSeq != 0 {
			return ErrStreamIdentity
		}
		l.binding = replicationBinding{Namespace: w.namespace, Owner: w.cfg.NodeID, Database: state.DatabaseID, History: cut.HistoryID, Cut: cut.K, Created: stream.CachedInfo().Created.UTC().Format(time.RFC3339Nano)}
		if err = syncDir(tmp); err != nil {
			return err
		}
		if err = syncDir(filepath.Dir(path)); err != nil {
			return err
		}
		l.pending = filepath.Base(tmp)
		if err = l.save(); err != nil {
			return err
		}
		keep = true
	}
	stream, err := l.stream(ctx)
	if err != nil {
		return err
	}
	if l.pending != "" {
		tmp := filepath.Join(filepath.Dir(path), l.pending)
		export := filepath.Join(tmp, "data")
		if err = l.ctl.bindPublication(ctx, l.js, l.base); err != nil {
			return err
		}
		data, err := json.Marshal(l.binding)
		if err != nil {
			return err
		}
		boot, err := l.provision(ctx, l.base, string(data))
		if err != nil {
			return err
		}
		if _, err = l.base.publishBootstrap(ctx, l.js, boot, 0, export, filepath.Dir(path), bootstrapLimit); err != nil {
			return err
		}
		if err = executeSQL(l.ctl.db, "UPDATE replication_work SET pending_export='' WHERE namespace=?", l.base.namespace); err != nil {
			return err
		}
		l.pending = ""
		if err = os.RemoveAll(tmp); err != nil {
			return err
		}
	}
	s, err := prepareSQL(l.ctl.db, "SELECT envelope FROM publication_progress WHERE subject=? AND created=?", l.envelopes().subject(), l.binding.Created)
	if err != nil {
		return err
	}
	defer s.Close()
	step, err := s.Step()
	if err != nil || step != zova.StepRow {
		return errors.Join(ErrStreamIdentity, err)
	}
	k, err := s.ColumnInt64(0)
	if err != nil {
		return err
	}
	l.number = uint64(k)
	cursor, err := l.ctl.publicationPosition(l.envelopes(), l.binding.Created)
	if err != nil {
		return err
	}
	if cursor > stream.CachedInfo().State.LastSeq || l.number < l.base.number {
		return ErrStreamIdentity
	}
	return nil
}

func (l *replicationLink) stream(ctx context.Context) (jetstream.Stream, error) {
	s, err := l.envelopes().envelopeStream(ctx, l.js)
	if err != nil {
		return nil, err
	}
	if s.CachedInfo().Created.UTC().Format(time.RFC3339Nano) != l.binding.Created {
		return nil, ErrStreamIdentity
	}
	return s, nil
}

func (l *replicationLink) openStandby(ctx context.Context, path string, found bool) error {
	_, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		if err = l.install(ctx, path, found); err != nil {
			return err
		}
	} else if err != nil {
		return err
	} else if !found {
		return ErrIdentityMismatch
	}
	stream, err := l.stream(ctx)
	if err != nil {
		return err
	}
	if l.cursor > stream.CachedInfo().State.LastSeq {
		return ErrStreamIdentity
	}
	l.standby, err = zova.OpenStandby(path)
	if err != nil {
		return err
	}
	p, err := l.standby.Positions()
	if err != nil {
		return err
	}
	// Receive can commit before the controller cursor. Replay that one frame.
	if p.Received.HistoryID != l.base.history || p.Received.K < l.number || p.Received.K > l.number+1 || l.number < l.base.number {
		return ErrSequenceGap
	}
	l.reader, err = zova.OpenWithOptions(path, zova.OpenOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	return l.verifyReader(l.reader)
}

func (l *replicationLink) verifyReader(reader *zova.DB) error {
	state, err := readWriterState(reader)
	if err != nil {
		return err
	}
	if state.Namespace != l.base.namespace || state.Owner != l.base.owner || state.NodeID != l.base.owner || state.DatabaseID != l.binding.Database {
		return ErrIdentityMismatch
	}
	return nil
}

func (l *replicationLink) install(ctx context.Context, path string, found bool) error {
	boot, err := l.js.Stream(ctx, l.base.streamName())
	if err != nil {
		return err
	}
	var b replicationBinding
	if err = json.Unmarshal([]byte(boot.CachedInfo().Config.Description), &b); err != nil {
		return err
	}
	if found && (b != l.binding || l.number != b.Cut || l.cursor != 0) {
		return ErrIdentityMismatch
	}
	l.binding = b
	if err = l.setBase(); err != nil {
		return err
	}
	boot, err = l.base.envelopeStream(ctx, l.js)
	if err != nil {
		return err
	}
	if _, err = l.stream(ctx); err != nil {
		return err
	}
	dir := filepath.Dir(path)
	tmp, err := os.MkdirTemp(filepath.Dir(dir), ".install-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	export, _, err := l.base.stageBootstrap(ctx, boot, 0, tmp, bootstrapLimit)
	if err != nil {
		return err
	}
	stage := filepath.Join(tmp, "set")
	if err = os.Mkdir(stage, 0700); err != nil {
		return err
	}
	staged := filepath.Join(stage, filepath.Base(path))
	if err = zova.CreateStandby(staged, export); err != nil {
		return err
	}
	s, err := zova.OpenStandby(staged)
	if err != nil {
		return err
	}
	pos, err := s.Positions()
	if err = errors.Join(err, s.Close()); err != nil {
		return err
	}
	if pos.Applied != pos.Received || pos.Applied.HistoryID != b.History || pos.Applied.K != b.Cut {
		return ErrIdentityMismatch
	}
	reader, err := zova.OpenWithOptions(staged, zova.OpenOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	if err = errors.Join(l.verifyReader(reader), reader.Close()); err != nil {
		return err
	}
	if !found {
		if err = l.save(); err != nil {
			return err
		}
	}
	// Remove only the empty directory made by namespacePath, never an old set.
	if err = os.Remove(dir); err != nil {
		return err
	}
	if err = os.Rename(stage, dir); err != nil {
		return err
	}
	return syncDir(filepath.Dir(dir))
}

func (n *Node) replicate(ctx context.Context) {
	l := n.link
	defer close(l.done)
	for ctx.Err() == nil {
		step, cancel := context.WithTimeout(ctx, l.broker.RequestTimeout)
		var err error
		var more bool
		if l.nc == nil || !l.nc.IsConnected() {
			err = l.connect()
		}
		if err == nil {
			if n.writer != nil {
				more, err = n.publishNext(step)
			} else {
				more, err = n.applyNext(step)
			}
		}
		cancel()
		if ctx.Err() != nil {
			return
		}
		n.mu.Lock()
		n.status.LastError = ""
		if err != nil {
			n.status.LastError = err.Error()
		}
		n.mu.Unlock()
		if more && err == nil {
			continue
		}
		delay := 100 * time.Millisecond
		if err != nil {
			delay = time.Second
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func (n *Node) publishNext(ctx context.Context) (bool, error) {
	l := n.link
	select {
	case <-l.producer.done:
		return false, errors.Join(errors.New("native producer stopped"), l.producer.err)
	default:
	}
	w := n.writer
	id := l.envelopes()
	w.mu.Lock()
	pos, err := w.db.HistoryPosition()
	var data []byte
	if err == nil && (pos.HistoryID != id.history || pos.K < l.number) {
		err = ErrIdentityMismatch
	}
	if err == nil && pos.K >= id.number {
		data, err = w.db.ReadEnvelope(id.history, id.number)
	}
	w.mu.Unlock()
	if err != nil || pos.K < id.number {
		return false, err
	}
	if err = l.ctl.publishEnvelope(ctx, l.js, id, data, envelopeLimit); err != nil {
		return false, err
	}
	l.number = id.number
	n.mu.Lock()
	n.status.Published = l.number
	n.mu.Unlock()
	return pos.K > l.number, nil
}

func (n *Node) applyNext(ctx context.Context) (bool, error) {
	l := n.link
	stream, err := l.stream(ctx)
	if err != nil {
		return false, err
	}
	last := stream.CachedInfo().State.LastSeq
	if last < l.cursor {
		return false, ErrStreamIdentity
	}
	if last == l.cursor {
		return false, nil
	}
	id := l.envelopes()
	cursor, err := id.receiveEnvelope(ctx, stream, l.cursor, l.standby, envelopeLimit)
	if err != nil {
		return false, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.status.Received = id.number
	if _, err = l.standby.Apply(0); err != nil {
		return false, err
	}
	p, err := l.standby.Positions()
	if err != nil {
		return false, err
	}
	if p.Applied != p.Received || p.Applied.K != id.number {
		return false, ErrSequenceGap
	}
	n.status.Applied = p.Applied.K
	close(l.changed)
	l.changed = make(chan struct{})
	if cursor > maxSequence {
		return false, ErrSequenceGap
	}
	if err = executeSQL(l.ctl.db, "UPDATE replication_work SET cursor=?,received=? WHERE namespace=?", int64(cursor), int64(id.number), id.namespace); err != nil {
		return false, err
	}
	l.cursor, l.number = cursor, id.number
	return cursor < last, nil
}
