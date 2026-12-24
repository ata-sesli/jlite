package cluster

import (
	"context"
	"encoding/json"
	"errors"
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
	"jlite/internal/transfer"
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
	base                    transfer.ID
	binding                 replicationBinding
	pending                 string
	cursor, number          uint64
	// producerMu guards producer once the loop runs, and its restarts.
	producerMu sync.Mutex
	producer   *nativeProducer
	standby    *zova.Standby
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
	l.producerMu.Lock()
	if l.producer != nil {
		err = l.producer.close()
		l.producer = nil
	}
	l.producerMu.Unlock()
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
	subject := transfer.NotifySubject(l.envelopes().Subject())
	if owner {
		subject = transfer.NotifySubject(l.base.AckSubject("*"))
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
	l.nc, l.js, err = l.base.Connect(l.cfg, l.broker)
	return err
}

func (l *replicationLink) load() (found bool, err error) {
	s, err := engine.PrepareSQL(l.ctl.db, "SELECT binding,cursor,received,pending_export FROM replication_work WHERE namespace=?", l.base.Namespace)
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
	if g := l.base.Grant; g != nil {
		if stored.Database != g.Database || stored.Namespace != l.base.Namespace {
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
	if g := l.base.Grant; g != nil && (b.History != g.History || b.Database != g.Database) {
		return jlite.ErrIdentityMismatch
	}
	if b.Namespace != l.base.Namespace || b.Owner != l.base.Owner || !jlite.ValidID(b.History) || b.Database == "" || b.Created == "" || b.Cut >= jlite.MaxSequence {
		return jlite.ErrIdentityMismatch
	}
	l.base.History, l.base.Number = b.History, b.Cut
	return nil
}

func (l *replicationLink) save() error {
	data, err := json.Marshal(l.binding)
	if err != nil {
		return err
	}
	l.number = l.base.Number
	if l.previousBinding != "" {
		return engine.ExecuteSQL(l.ctl.db, "UPDATE replication_work SET binding=?,cursor=0,received=?,pending_export=? WHERE namespace=? AND binding=?", string(data), int64(l.number), l.pending, l.base.Namespace, l.previousBinding)
	}
	return engine.ExecuteSQL(l.ctl.db, "INSERT INTO replication_work VALUES(?,?,0,?,?)", l.base.Namespace, string(data), int64(l.number), l.pending)
}

func (r *Runtime) openReplicated(path string, p jlite.Placement) (*Node, error) {
	a, revision := p.Assignment, p.Revision
	cfg := r.cfg
	if revision != 0 {
		cfg.Namespaces = []jlite.Assignment{a}
		// The placement omits the owner's local restore source.
		if local, err := r.cfg.Assignment(a.Namespace); err == nil {
			cfg.Namespaces[0].Restore = local.Restore
		} else if cfg.Namespaces[0].Restore, err = r.controller.restoreSource(a.Namespace); err != nil {
			return nil, err
		}
	}
	l := &replicationLink{
		policy: a.Policy, refreshBytes: streamLimit / 4, path: path, replicas: a.Replicas, acks: make(map[string]standbyAck),
		cfg: cfg, revision: revision, broker: r.options.Broker, ctl: r.controller, metrics: r.metrics,
		base: transfer.ID{Namespace: a.Namespace, Owner: a.Owner, History: "initial", Epoch: p.OwnershipEpoch, Bootstrap: true, Grant: p.Grant},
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
		l.base.Replicas = s.CachedInfo().Config.Replicas
	} else if r.server != nil {
		l.base.Replicas = r.server.replicas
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
	n.status.HistoryID = l.base.History
	worker, stop := context.WithCancel(context.Background())
	l.cancel = stop
	go n.replicate(worker)
	return n, nil
}

func (l *replicationLink) envelopes() transfer.ID {
	id := l.base
	id.Bootstrap = false
	id.Number = l.number + 1
	return id
}

func (l *replicationLink) stream(ctx context.Context) (jetstream.Stream, error) {
	s, err := l.envelopes().EnvelopeStream(ctx, l.js)
	if err != nil {
		return nil, err
	}
	if s.CachedInfo().Created.UTC().Format(time.RFC3339Nano) != l.binding.Created {
		return nil, jlite.ErrStreamIdentity
	}
	return s, nil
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
