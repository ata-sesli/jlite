package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
)

const (
	envelopeLimit = 64 << 20
	// streamLimit is an envelope stream's capacity and a bootstrap
	// stream's initial one.
	streamLimit = 1 << 30
)

// One static history per namespace. The bootstrap stream advertises the exact
// export and envelope stream incarnation. Only the owner may provision it.
type replicationBinding struct {
	SkippedThrough                               uint64 `json:",omitempty"`
	Start, Cursor                                uint64
	Alternate                                    bool
	Namespace, Owner, Database, History, Created string
	Cut                                          uint64
}

type localBinding struct {
	replicationBinding
	Set string
}

type replicationLink struct {
	// exports is held while a bootstrap export copies the set's members;
	// a store bind waits for it.
	exports          sync.Mutex
	previousBinding  string
	revision         uint64
	policy           jlite.NamespacePolicy
	refreshRequested bool
	set              string
	refresh          *refreshWork
	lastCheck        time.Time
	refreshBytes     uint64

	path                    string
	replicas                []string
	acks                    map[string]standbyAck
	reported                standbyAck
	lastReport, lastCollect time.Time
	cfg                     jlite.Config
	broker                  jlite.ConnectionOptions
	ctl                     *controller
	base                    transferID
	binding                 replicationBinding
	pending                 string
	cursor, number          uint64
	producer                *nativeProducer
	standby                 *zova.Standby
	// readers serves standby reads. Reads share readMu; applying,
	// installing a generation and closing hold it alone.
	readers *zova.Pool
	readMu  sync.RWMutex
	nc      *nats.Conn
	js      jetstream.JetStream
	cancel  context.CancelFunc
	done    chan struct{}
	// changed fires on each change of the node's status; it is used under
	// the node's mu, like the status.
	changed engine.Broadcast
	// sub delivers stream notifications: acknowledgements to the owner and
	// envelopes to a standby. Each one signals notify.
	sub     *nats.Subscription
	notify  chan struct{}
	acksDue atomic.Bool
	// auth is the owner's authority chain in managed mode. Nothing is
	// published past its confirmed cut.
	auth    *authority
	metrics *metrics
}

func (l *replicationLink) close() (err error) {
	if l.nc != nil {
		l.nc.Close()
	}
	if l.producer != nil {
		err = l.producer.close()
	}
	l.readMu.Lock()
	if l.readers != nil {
		err = errors.Join(err, l.readers.Close())
		l.readers = nil
	}
	l.readMu.Unlock()
	if l.standby != nil {
		err = errors.Join(err, l.standby.Close())
	}
	return err
}

// listen subscribes to the notifications the loop waits on: acknowledgements
// for the owner, envelopes of the current history for a standby. The flush
// makes the subscription active before the pass that follows reads state.
func (l *replicationLink) listen(ctx context.Context, owner bool) error {
	subject := notifySubject(l.envelopes().subject())
	if owner {
		subject = notifySubject(l.base.ackSubject("*"))
	}
	if l.sub != nil && l.sub.Subject == subject && l.sub.IsValid() {
		return nil
	}
	if l.sub != nil {
		_ = l.sub.Unsubscribe()
	}
	var err error
	l.sub, err = l.nc.Subscribe(subject, func(*nats.Msg) {
		l.acksDue.Store(true)
		select {
		case l.notify <- struct{}{}:
		default:
		}
	})
	if err == nil {
		err = l.nc.FlushWithContext(ctx)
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
	s, err := engine.PrepareSQL(l.ctl.db, "SELECT binding,cursor,received,pending_export FROM replication_work WHERE namespace=?", l.base.namespace)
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
		return false, errors.Join(jlite.ErrIdentityMismatch, err)
	}
	var stored localBinding
	if err = json.Unmarshal([]byte(data), &stored); err != nil {
		return false, err
	}
	if stored.Set != "" && (!strings.HasPrefix(stored.Set, ".generation-") || filepath.Base(stored.Set) != stored.Set) {
		return false, jlite.ErrIdentityMismatch
	}
	if g := l.base.grant; g != nil {
		if stored.Database != g.Database || stored.Namespace != l.base.namespace {
			return false, jlite.ErrIdentityMismatch
		}
		if stored.Owner != g.Node {
			// The successor exports from the standby generation it promoted.
			// A standby of an earlier lineage installs the new history.
			cut, e := engine.DecodeToken(g.Cut)
			if l.cfg.NodeID == g.Node && (e != nil || stored.Owner != g.Source || cut.HistoryID != stored.History || stored.Set == "") {
				return false, jlite.ErrIdentityMismatch
			}
			l.previousBinding = data
			return false, nil
		}
	}
	l.binding, l.set = stored.replicationBinding, stored.Set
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
		return false, errors.Join(jlite.ErrIdentityMismatch, err)
	}
	l.cursor, l.number = uint64(cursor), uint64(number)
	return true, l.setBase()
}

func (l *replicationLink) setBase() error {
	b := l.binding
	if g := l.base.grant; g != nil && (b.History != g.History || b.Database != g.Database) {
		return jlite.ErrIdentityMismatch
	}
	if b.Namespace != l.base.namespace || b.Owner != l.base.owner || !jlite.ValidID(b.History) || b.Database == "" || b.Created == "" || b.Cut >= jlite.MaxSequence {
		return jlite.ErrIdentityMismatch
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
	if l.previousBinding != "" {
		return engine.ExecuteSQL(l.ctl.db, "UPDATE replication_work SET binding=?,cursor=0,received=?,pending_export=? WHERE namespace=? AND binding=?", string(data), int64(l.number), l.pending, l.base.namespace, l.previousBinding)
	}
	return engine.ExecuteSQL(l.ctl.db, "INSERT INTO replication_work VALUES(?,?,0,?,?)", l.base.namespace, string(data), int64(l.number), l.pending)
}

func (r *Runtime) openReplicated(path string, p jlite.Placement) (*Node, error) {
	a, revision := p.Assignment, p.Revision
	cfg := r.cfg
	if revision != 0 {
		cfg.Namespaces = []jlite.Assignment{a}
		// The placement omits the owner's local restore source.
		if local, err := r.cfg.Assignment(a.Namespace); err == nil {
			cfg.Namespaces[0].Restore = local.Restore
		}
	}
	l := &replicationLink{
		policy: a.Policy, refreshBytes: streamLimit / 4, path: path, replicas: a.Replicas, acks: make(map[string]standbyAck),
		cfg: cfg, revision: revision, broker: r.options.Broker, ctl: r.controller, metrics: r.metrics,
		base: transferID{namespace: a.Namespace, owner: a.Owner, history: "initial", epoch: p.OwnershipEpoch, bootstrap: true, grant: p.Grant},
		done: make(chan struct{}), notify: make(chan struct{}, 1),
	}
	if r.options.RefreshBytes != 0 {
		l.refreshBytes = min(l.refreshBytes, r.options.RefreshBytes)
	}
	n := &Node{epoch: p.OwnershipEpoch, link: l, status: jlite.NodeStatus{OwnershipEpoch: p.OwnershipEpoch, NodeID: r.cfg.NodeID, Namespace: a.Namespace, AssignmentRevision: revision, Role: "standby"}}
	found, err := l.load()
	if err != nil {
		return nil, err
	}
	if err = l.connect(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if r.cluster != nil {
		// An initial history keeps as many copies as the control stream.
		s, err := r.control(ctx, false)
		if err != nil {
			return nil, errors.Join(err, l.close())
		}
		l.base.replicas = s.CachedInfo().Config.Replicas
	}
	if a.Owner == r.cfg.NodeID {
		n.status.Role = "owner"
		if r.cluster != nil {
			l.auth = &authority{r: r, grant: authorityGrant{namespace: a.Namespace, owner: r.cfg.NodeID, identity: r.controller.identity, epoch: p.OwnershipEpoch}}
			err = l.auth.attach(ctx)
		}
		if found && err == nil {
			_, err = os.Stat(path)
		}
		if err == nil {
			n.writer, err = engine.OpenWriter(path, a.Namespace, cfg, r.options.Writer, r.options.writerMetrics, true)
		}
		if err == nil {
			err = l.openSource(ctx, n.writer, path, found)
			if err == nil {
				err = l.retireRemoved(n.writer)
			}
			if err == nil {
				_, err = l.openAcks(ctx)
			}
			if err == nil && p.Grant != nil {
				l.dropRetired(ctx)
			}
		}
		n.status.Published = l.number
		n.status.SkippedThrough = l.binding.SkippedThrough
		if l.auth != nil {
			n.status.Confirmed = l.auth.through.K
		}
	} else {
		err = l.openStandby(ctx, path, found)
		if err == nil {
			err = l.cleanGenerations()
		}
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
	n.status.BootstrapCut = l.binding.Cut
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
		stream, err = l.js.CreateStream(ctx, jetstream.StreamConfig{Name: id.streamName(), Subjects: []string{id.subject()}, Description: description, Storage: jetstream.FileStorage, Replicas: id.streamReplicas(), MaxBytes: streamLimit, Discard: jetstream.DiscardNew, MaxMsgSize: transferChunk + 4096, RePublish: republish(id.subject())})
	}
	if err != nil {
		return nil, err
	}
	if stream.CachedInfo().Config.Description != description {
		return nil, jlite.ErrStreamIdentity
	}
	return id.envelopeStream(ctx, l.js)
}

func (l *replicationLink) openSource(ctx context.Context, w *engine.Writer, path string, found bool) error {
	state, err := w.State()
	if err != nil {
		return err
	}
	if found || l.base.grant != nil {
		status, err := wStatus(w)
		if err != nil {
			return err
		}
		if !status.Enabled || status.Invalidated || found && (status.HistoryID != l.base.history || state.DatabaseID != l.binding.Database) {
			return jlite.ErrIdentityMismatch
		}
		if g := l.base.grant; g != nil && (status.HistoryID != g.History || state.DatabaseID != g.Database) {
			return jlite.ErrIdentityMismatch
		}
	}
	err = w.Reopen(func(db *zova.DB) (err error) {
		l.producer, err = startNativeProducer(db, path)
		return err
	})
	if err != nil {
		return err
	}
	if !found {
		if err = l.exportCut(ctx, w, path, state); err != nil {
			return err
		}
	}
	if l.auth != nil {
		l.auth.history = l.base.history
		if l.auth.through.HistoryID != l.auth.history {
			l.auth.through = zova.ReplicationPosition{}
		}
	}
	if err = l.loadRefresh(); err != nil {
		return err
	}
	if l.refresh != nil && l.refresh.Reset {
		return nil
	}
	stream, err := l.stream(ctx)
	if errors.Is(err, jetstream.ErrStreamNotFound) && l.pending == "" {
		if l.refresh != nil {
			work := *l.refresh
			work.Reset = true
			return l.changeRefresh(work)
		}
		return l.beginRefresh(ctx, true)
	}
	if err != nil {
		return err
	}
	if l.pending != "" {
		if err = l.shipExport(ctx, w, path); err != nil {
			return err
		}
	}
	k, published, err := engine.SelectInt(l.ctl.db, "SELECT envelope FROM publication_progress WHERE subject=? AND created=?", l.envelopes().subject(), l.binding.Created)
	if err != nil {
		return err
	}
	if !published {
		return jlite.ErrStreamIdentity
	}
	l.number = uint64(k)
	cursor, err := l.ctl.publicationPosition(l.envelopes(), l.binding.Created)
	if err != nil {
		return err
	}
	if cursor > stream.CachedInfo().State.LastSeq || l.number < l.base.number {
		return jlite.ErrStreamIdentity
	}
	return nil
}

// exportCut exports a new bootstrap cut and records it as the pending
// export. Until the controller records this cut, no transport data may be
// published.
func (l *replicationLink) exportCut(ctx context.Context, w *engine.Writer, path string, state engine.WriterState) (err error) {
	tmp, err := os.MkdirTemp(filepath.Dir(path), ".export-")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = os.RemoveAll(tmp)
		}
	}()
	var cut zova.ReplicationPosition
	l.exports.Lock()
	err = w.Locked(func(db *zova.DB) (err error) {
		cut, err = db.ExportBootstrap(filepath.Join(tmp, "data"), "jlite-bootstrap")
		return err
	})
	l.exports.Unlock()
	if err != nil {
		return err
	}
	l.base.history, l.base.number = cut.HistoryID, cut.K
	if g := l.base.grant; g != nil && cut.HistoryID != g.History {
		return jlite.ErrObsoleteHistory
	}
	stream, err := l.provision(ctx, l.envelopes(), "")
	if err != nil {
		return err
	}
	if stream.CachedInfo().State.LastSeq != 0 {
		return jlite.ErrStreamIdentity
	}
	l.binding = replicationBinding{Namespace: w.Name(), Owner: l.cfg.NodeID, Database: state.DatabaseID, History: cut.HistoryID, Cut: cut.K, SkippedThrough: cut.K, Created: stream.CachedInfo().Created.UTC().Format(time.RFC3339Nano)}
	if err = engine.SyncDir(tmp); err != nil {
		return err
	}
	if err = engine.SyncDir(filepath.Dir(path)); err != nil {
		return err
	}
	l.pending = filepath.Base(tmp)
	return l.save()
}

// shipExport publishes the pending export as the bootstrap stream, then
// clears it.
func (l *replicationLink) shipExport(ctx context.Context, w *engine.Writer, path string) error {
	tmp := filepath.Join(filepath.Dir(path), l.pending)
	if l.auth != nil {
		// An export ships state. Confirm its cut before it leaves.
		if err := l.auth.confirm(ctx, w, l.binding.Cut); err != nil {
			return err
		}
	}
	if err := l.ctl.bindPublication(ctx, l.js, l.base); err != nil {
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
	if _, err = l.base.publishBootstrap(ctx, l.js, boot, 0, filepath.Join(tmp, "data"), filepath.Dir(path)); err != nil {
		return err
	}
	if err = engine.ExecuteSQL(l.ctl.db, "UPDATE replication_work SET pending_export='' WHERE namespace=?", l.base.namespace); err != nil {
		return err
	}
	l.pending = ""
	return os.RemoveAll(tmp)
}

func (l *replicationLink) stream(ctx context.Context) (jetstream.Stream, error) {
	s, err := l.envelopes().envelopeStream(ctx, l.js)
	if err != nil {
		return nil, err
	}
	if s.CachedInfo().Created.UTC().Format(time.RFC3339Nano) != l.binding.Created {
		return nil, jlite.ErrStreamIdentity
	}
	return s, nil
}

func (l *replicationLink) openStandby(ctx context.Context, path string, found bool) error {
	if !found {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			return errors.Join(jlite.ErrIdentityMismatch, err)
		}
		return l.install(ctx, nil)
	}
	stream, err := l.stream(ctx)
	if errors.Is(err, jlite.ErrStreamIdentity) {
		return l.install(ctx, nil)
	}
	if err != nil {
		return err
	}
	st := stream.CachedInfo().State
	if l.cursor > st.LastSeq {
		return jlite.ErrStreamIdentity
	}
	if st.FirstSeq > l.cursor+1 {
		return l.install(ctx, nil)
	}
	active := filepath.Join(filepath.Dir(path), l.set, filepath.Base(path))
	if _, err = os.Stat(active); errors.Is(err, os.ErrNotExist) {
		return l.install(ctx, nil)
	}
	l.standby, err = zova.OpenStandby(active)
	if err != nil {
		var ze *zova.Error
		if errors.As(err, &ze) && ze.Status == zova.StatusReplicationNeedsBootstrap {
			return l.install(ctx, nil)
		}
		return err
	}
	p, err := l.standby.Positions()
	if err != nil {
		return err
	}
	// An interrupted receipt can put Zova one envelope ahead of our cursor.
	if p.Received.HistoryID != l.base.history || p.Received.K < l.number || p.Received.K > l.number+1 || l.number < l.base.number {
		return jlite.ErrSequenceGap
	}
	l.readers, err = zova.OpenPool(active, zova.PoolOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	return l.verifyReaders(l.readers)
}

// read runs fn on a standby reader.
func (l *replicationLink) read(fn func(*zova.DB) error) error {
	l.readMu.RLock()
	defer l.readMu.RUnlock()
	if l.readers == nil {
		return jlite.ErrNodeClosed
	}
	return engine.WithReader(l.readers, fn)
}

func (l *replicationLink) verifyReaders(readers *zova.Pool) error {
	var state engine.WriterState
	err := engine.WithReader(readers, func(db *zova.DB) (err error) {
		state, err = engine.ReadState(db)
		return err
	})
	if err != nil {
		return err
	}
	if state.Namespace != l.base.namespace || state.Owner != l.base.owner || state.NodeID != l.base.owner || state.DatabaseID != l.binding.Database {
		return jlite.ErrIdentityMismatch
	}
	return nil
}

// Build and verify a complete isolated set before committing its directory
// and both cursors in a single controller write. The old reader stays live
// throughout download. A restart chooses only the committed generation.
func (l *replicationLink) install(ctx context.Context, n *Node) (err error) {
	start := time.Now()
	var size uint64
	defer func() {
		switch {
		case err == nil:
			l.metrics.bootstraps.Add(1)
			l.metrics.bootstrapBytes.Add(size)
			l.metrics.bootstrap.since(start)
			if n != nil {
				l.metrics.rebootstraps.Add(1)
			}
		case errors.Is(err, errOversized):
		case errors.Is(err, errTransfer) || errors.Is(err, errBootstrapInvalid):
			l.metrics.verifyFailures.Add(1)
		}
	}()
	boot, err := l.js.Stream(ctx, l.base.streamName())
	if err != nil {
		return err
	}
	var b replicationBinding
	if err = json.Unmarshal([]byte(boot.CachedInfo().Config.Description), &b); err != nil {
		return err
	}
	if l.binding.History != "" && !l.binding.sameDatabase(b) {
		return jlite.ErrIdentityMismatch
	}
	candidate := replicationLink{binding: b, base: l.base, js: l.js, number: b.Cut, cursor: b.Cursor}
	if err = candidate.setBase(); err != nil {
		return err
	}
	boot, err = candidate.base.envelopeStream(ctx, l.js)
	if err != nil {
		return err
	}
	stream, err := candidate.stream(ctx)
	if err != nil {
		return err
	}
	if b.Cut < l.number {
		return jlite.ErrSequenceGap
	}
	state := stream.CachedInfo().State
	if b.Cursor > state.LastSeq || b.Cursor+1 < state.FirstSeq {
		return jlite.ErrSequenceGap
	}
	dir := filepath.Dir(l.path)
	tmp, err := os.MkdirTemp(dir, ".download-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	free, err := freeBytes(l.path)
	if err != nil {
		return err
	}
	// The download and its extracted copy coexist until activation.
	export, _, err := candidate.base.stageBootstrap(ctx, boot, b.Start, tmp, int64(max(free/2, 1)))
	if err != nil {
		// A fresh export would be no smaller. Free disk space instead.
		if errors.Is(err, errOversized) {
			return fmt.Errorf("%w: half the free disk space", err)
		}
		if errors.Is(err, errTransfer) || errors.Is(err, jlite.ErrSequenceGap) {
			return errors.Join(err, l.requestRefresh(ctx, b))
		}
		return err
	}
	stage, err := os.MkdirTemp(dir, ".generation-")
	if err != nil {
		return err
	}
	keep := false
	defer func() {
		if !keep {
			_ = candidate.close()
			_ = os.RemoveAll(stage)
		}
	}()
	staged := filepath.Join(stage, filepath.Base(l.path))
	if err = zova.CreateStandby(staged, export); err != nil {
		var ze *zova.Error
		if errors.As(err, &ze) && (ze.Status == zova.StatusReplicationNeedsBootstrap || ze.Status == zova.StatusReplicationEnvelopeCorrupt) {
			return errors.Join(errBootstrapInvalid, err, l.requestRefresh(ctx, b))
		}
		return err
	}
	candidate.standby, err = zova.OpenStandby(staged)
	if err != nil {
		return err
	}
	pos, err := candidate.standby.Positions()
	if err != nil {
		return err
	}
	if pos.Applied != pos.Received || pos.Applied.HistoryID != b.History || pos.Applied.K != b.Cut {
		return errors.Join(errBootstrapInvalid, jlite.ErrIdentityMismatch)
	}
	candidate.readers, err = zova.OpenPool(staged, zova.PoolOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	if err = candidate.verifyReaders(candidate.readers); err != nil {
		return errors.Join(errBootstrapInvalid, err)
	}
	if size, err = setBytes(staged); err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(stage, ".jlite-generation"), []byte(b.Database), 0600); err != nil {
		return err
	}
	if err = engine.SyncDir(stage); err != nil {
		return err
	}
	if err = engine.SyncDir(dir); err != nil {
		return err
	}
	data, err := json.Marshal(localBinding{b, filepath.Base(stage)})
	if err != nil {
		return err
	}
	if n != nil {
		n.mu.Lock()
		defer n.mu.Unlock()
		if b.Cut < n.status.Received {
			return jlite.ErrSequenceGap
		}
	}
	keep = true // a failed controller commit can have an uncertain outcome
	if err = engine.ExecuteSQL(l.ctl.db, `INSERT INTO replication_work VALUES(?,?,?,?,'')
 ON CONFLICT(namespace) DO UPDATE SET binding=excluded.binding,cursor=excluded.cursor,received=excluded.received`,
		b.Namespace, string(data), int64(b.Cursor), int64(b.Cut)); err != nil {
		return err
	}
	l.readMu.Lock()
	oldReaders, oldStandby, oldSet := l.readers, l.standby, l.set
	l.binding, l.base, l.number, l.cursor, l.set = b, candidate.base, b.Cut, b.Cursor, filepath.Base(stage)
	l.readers, l.standby = candidate.readers, candidate.standby
	l.readMu.Unlock()
	if n != nil {
		n.status.Received, n.status.Applied, n.status.BootstrapCut = b.Cut, b.Cut, b.Cut
		l.changed.Fire()
	}
	if oldReaders != nil {
		err = errors.Join(oldReaders.Close(), oldStandby.Close())
	}
	if err == nil && oldSet != "" {
		err = os.RemoveAll(filepath.Join(dir, oldSet))
	}
	return err
}

func (n *Node) replicate(ctx context.Context) {
	l := n.link
	defer close(l.done)
	start, caughtUp := time.Now(), n.writer != nil
	for ctx.Err() == nil {
		timeout := l.broker.RequestTimeout
		if l.refresh != nil || n.writer == nil {
			timeout = max(timeout, time.Minute)
		}
		// Captured before publishing so a commit during the pass wakes the
		// next one. Confirmation then follows the commit without polling.
		var wake <-chan struct{}
		if n.writer != nil {
			wake = n.writer.Changes()
		}
		step, cancel := context.WithTimeout(ctx, timeout)
		more, err := n.pass(step, func() {
			if !caughtUp {
				caughtUp = true
				l.metrics.catchUp.since(start)
			}
		})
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
		// Commits and stream notifications drive the loop. Core delivery
		// may drop a notification, and a new export has none, so it still
		// checks once a second. Zova's producer cuts a commit into an
		// envelope on its own thread without a notification: while a commit
		// is unpublished, the owner checks again shortly.
		delay := time.Second
		if err != nil {
			wake = nil
		} else if n.writer != nil && n.unpublished() {
			delay = 2 * time.Millisecond
		}
		select {
		case <-ctx.Done():
			return
		case <-wake:
		case <-l.notify:
		case <-time.After(delay):
		}
	}
}

// pass runs one step of the replication loop. An owner confirms its
// commits, maintains its source and collects acknowledgements; a standby
// applies the next envelope, calling caughtUp when none is left, and
// reports its position. more asks for another pass at once.
func (n *Node) pass(ctx context.Context, caughtUp func()) (more bool, err error) {
	l := n.link
	if l.nc == nil || !l.nc.IsConnected() {
		if err = l.connect(); err != nil {
			return false, err
		}
	}
	if err = l.listen(ctx, n.writer != nil); err != nil {
		return false, err
	}
	if n.writer == nil {
		if more, err = n.applyNext(ctx); err != nil {
			return more, err
		}
		if !more {
			caughtUp()
		}
		if !more || time.Since(l.lastReport) > time.Second {
			err = l.report(ctx)
		}
		return more, err
	}
	if err = n.confirmLocal(ctx); err != nil {
		return false, err
	}
	if more, err = n.maintainSource(ctx); err != nil {
		return more, err
	}
	// Publication does not depend on a responding standby.
	if l.policy.Write == "published" {
		n.observeProgress()
	}
	err = l.collect(ctx, n.writer)
	n.observeProgress()
	return more, err
}

// unpublished reports a commit whose envelope is not yet published. The
// producer may not have cut it yet.
func (n *Node) unpublished() bool {
	token, err := n.writer.Token()
	if err != nil {
		return false
	}
	committed, err := engine.DecodeToken(token)
	return err == nil && committed.HistoryID == n.link.base.history && committed.K > n.link.number
}

func (n *Node) publishNext(ctx context.Context) (bool, error) {
	l := n.link
	select {
	case <-l.producer.done:
		status, err := wStatus(n.writer)
		if err != nil {
			return false, err
		}
		if status.Invalidated || status.HistoryID != l.base.history {
			return false, jlite.ErrIdentityMismatch
		}
		_ = l.producer.close()
		replacement, err := runNativeProducer(l.path)
		if err != nil {
			return false, err
		}
		l.producer = replacement
		return true, nil
	default:
	}
	w := n.writer
	id := l.envelopes()
	var pos zova.ReplicationPosition
	var data []byte
	err := w.Locked(func(db *zova.DB) (err error) {
		pos, err = db.HistoryPosition()
		if err == nil && (pos.HistoryID != id.history || pos.K < l.number) {
			err = jlite.ErrIdentityMismatch
		}
		if err == nil && pos.K >= id.number {
			data, err = db.ReadEnvelope(id.history, id.number)
		}
		return err
	})
	if err != nil || pos.K < id.number {
		return false, err
	}
	if l.auth != nil {
		err = l.auth.confirm(ctx, w, id.number)
		n.noteAuthority()
		if err != nil {
			return false, err
		}
	}
	if err = l.ctl.publishEnvelope(ctx, l.js, id, data, envelopeLimit); err != nil {
		return false, err
	}
	l.number = id.number
	return pos.K > l.number, nil
}

func (n *Node) applyNext(ctx context.Context) (bool, error) {
	l := n.link
	stream, err := l.stream(ctx)
	if errors.Is(err, jlite.ErrStreamIdentity) {
		return true, l.install(ctx, n)
	}
	if err != nil {
		return false, err
	}
	if stream.CachedInfo().State.FirstSeq > l.cursor+1 {
		return true, l.install(ctx, n)
	}
	last := stream.CachedInfo().State.LastSeq
	if last < l.cursor {
		return false, jlite.ErrStreamIdentity
	}
	if last == l.cursor {
		if time.Since(l.lastCheck) > time.Second {
			l.lastCheck = time.Now()
			boot, err := l.base.envelopeStream(ctx, l.js)
			if err != nil {
				return false, err
			}
			var current replicationBinding
			if err = json.Unmarshal([]byte(boot.CachedInfo().Config.Description), &current); err != nil {
				return false, err
			}
			if current.Cut > l.number {
				return true, l.install(ctx, n)
			}
		}
		return false, nil
	}
	id := l.envelopes()
	cursor, err := id.receiveEnvelope(ctx, stream, l.cursor, l.standby, envelopeLimit)
	if err != nil {
		if errors.Is(err, errTransfer) {
			return false, errors.Join(err, l.requestRefresh(ctx, l.binding))
		}
		return false, err
	}
	n.mu.Lock()
	n.status.Received = id.number
	l.changed.Fire()
	n.mu.Unlock()
	// Report native receipt independently of application. A failed report
	// must not stop application or the later cumulative report.
	if l.policy.Write == "replicated" {
		reportCtx, cancel := context.WithTimeout(ctx, l.broker.RequestTimeout)
		_ = l.report(reportCtx)
		cancel()
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	l.readMu.Lock()
	_, err = l.standby.Apply(0)
	l.readMu.Unlock()
	if err != nil {
		return false, err
	}
	p, err := l.standby.Positions()
	if err != nil {
		return false, err
	}
	if p.Applied != p.Received || p.Applied.K != id.number {
		return false, jlite.ErrSequenceGap
	}
	n.status.Applied = p.Applied.K
	l.changed.Fire()
	if cursor > jlite.MaxSequence {
		return false, jlite.ErrSequenceGap
	}
	if err = engine.ExecuteSQL(l.ctl.db, "UPDATE replication_work SET cursor=?,received=? WHERE namespace=?", int64(cursor), int64(id.number), id.namespace); err != nil {
		return false, err
	}
	l.cursor, l.number = cursor, id.number
	return cursor < last, nil
}

// Reap only completed sets belonging to this database. An interrupted switch
// may leave either the old set or the uncommitted candidate beside the winner.
func (l *replicationLink) cleanGenerations() error {
	dir := filepath.Dir(l.path)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), ".generation-") || e.Name() == l.set {
			continue
		}
		set := filepath.Join(dir, e.Name())
		marker, err := os.ReadFile(filepath.Join(set, ".jlite-generation"))
		if err == nil && string(marker) == l.binding.Database {
			if err = os.RemoveAll(set); err != nil {
				return err
			}
		}
	}
	return nil
}
