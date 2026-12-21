package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/transfer"
)

// Both exports retain their own native floor until the new manifest is
// durable. The controller journals the upload before the first frame.
type refreshWork struct {
	Next   replicationBinding
	Dir    string
	Reset  bool
	Bridge bool
}

func (b replicationBinding) pin() string {
	if b.Alternate {
		return "jlite-next"
	}
	return "jlite-bootstrap"
}

func wStatus(w *engine.Writer) (status zova.ReplicationStatus, err error) {
	err = w.Locked(func(db *zova.DB) (err error) {
		status, err = db.ReplicationStatus()
		return err
	})
	return status, err
}

func (l *replicationLink) loadRefresh() (err error) {
	s, err := engine.PrepareSQL(l.ctl.db, "SELECT work FROM bootstrap_refresh WHERE namespace=?", l.base.Namespace)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil || step == zova.StepDone {
		return err
	}
	data, ok, err := s.ColumnText(0)
	if err != nil || !ok {
		return errors.Join(jlite.ErrIdentityMismatch, err)
	}
	var work refreshWork
	if err = json.Unmarshal([]byte(data), &work); err != nil {
		return err
	}
	if !strings.HasPrefix(work.Dir, ".export-") || filepath.Base(work.Dir) != work.Dir || !l.binding.sameDatabase(work.Next) || work.Next.Cut < l.binding.Cut {
		return jlite.ErrIdentityMismatch
	}
	l.refresh = &work
	return nil
}

func (b replicationBinding) sameDatabase(other replicationBinding) bool {
	return b.Namespace == other.Namespace && b.Owner == other.Owner && b.Database == other.Database && b.History == other.History
}

func (n *Node) maintainSource(ctx context.Context) (bool, error) {
	l := n.link
	if l.refresh != nil {
		if !l.refresh.Reset {
			if _, err := l.stream(ctx); errors.Is(err, jetstream.ErrStreamNotFound) {
				work := *l.refresh
				work.Reset = true
				return true, l.changeRefresh(work)
			} else if err != nil {
				return false, err
			}
		}
		if l.number < l.refresh.Next.Cut && !l.refresh.Reset && !l.refresh.Bridge {
			_, err := n.publishNext(ctx)
			var ze *zova.Error
			if errors.As(err, &ze) && ze.Status == zova.StatusReplicationHistoryUnavailable {
				work := *l.refresh
				work.Bridge = true
				return true, l.changeRefresh(work)
			}
			return true, l.dropForeign(ctx, err)
		}
		return true, l.dropForeign(ctx, l.finishRefresh(ctx, n))
	}
	if time.Since(l.lastCheck) >= time.Second {
		l.lastCheck = time.Now()
		stream, err := l.stream(ctx)
		if errors.Is(err, jetstream.ErrStreamNotFound) {
			return true, l.beginRefresh(ctx, true)
		}
		if err != nil {
			return false, err
		}
		state := stream.CachedInfo().State
		status, err := wStatus(n.writer)
		if err != nil {
			return false, err
		}
		if status.Invalidated || status.HistoryID != l.base.History {
			return false, jlite.ErrIdentityMismatch
		}
		boot, err := l.base.EnvelopeStream(ctx, l.js)
		if errors.Is(err, jetstream.ErrStreamNotFound) {
			return true, l.beginRefresh(ctx, false)
		}
		if err != nil {
			return false, err
		}
		bs := boot.CachedInfo().State
		n.mu.Lock()
		n.status.TransportBytes = state.Bytes + bs.Bytes
		n.mu.Unlock()
		// Prefer early reclamation after all standbys have received the tip.
		caughtUp := true
		for _, node := range l.replicas {
			a, ok := l.acks[node]
			if !ok || a.Received < l.number {
				caughtUp = false
				break
			}
		}
		threshold := l.refreshBytes
		if caughtUp {
			threshold = max(1, threshold/2)
		}
		if l.refreshRequested || bs.Msgs == 0 || bs.NumDeleted != 0 || bs.FirstSeq > l.binding.Start+1 || state.Bytes >= threshold || status.RetainedBytes >= historyBudget*3/4 || state.NumDeleted != 0 || state.FirstSeq > l.binding.Cursor+1 {
			return true, l.beginRefresh(ctx, false)
		}
	}
	more, err := n.publishNext(ctx)
	var ze *zova.Error
	if errors.As(err, &ze) && ze.Status == zova.StatusReplicationHistoryUnavailable {
		return true, l.beginRefresh(ctx, false)
	}
	return more, l.dropForeign(ctx, err)
}

// dropForeign deletes an envelope stream holding a message this owner did
// not publish. Nothing can be published past it, and the message was never
// applied. The next pass finds the stream lost and rebuilds it from a fresh
// export, which standbys install. The error stays visible for that pass.
// dropHistory deletes the envelope, bootstrap and acknowledgement streams of
// a retired history of namespace ns. Standbys of that lineage install the
// successor's history instead, so nothing reads them again, and each stream
// would otherwise keep its storage reservation. It reports whether every
// stream is gone; a broker that denies the delete leaves them.
func dropHistory(ctx context.Context, js jetstream.JetStream, ns, history string) bool {
	retired := transfer.ID{Namespace: ns, History: history}
	// The retired lineage's bootstrap is the namespace's initial one or
	// the one named by its own grant.
	initial := transfer.ID{Namespace: ns, Bootstrap: true}
	lineage := transfer.ID{Namespace: ns, Bootstrap: true, Grant: &jlite.SuccessorGrant{History: history}}
	gone := true
	for _, name := range []string{retired.StreamName(), retired.AckStream(), initial.StreamName(), lineage.StreamName()} {
		if err := js.DeleteStream(ctx, name); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
			gone = false
		}
	}
	return gone
}

// dropRetired deletes the streams of the history a successor took over
// from, best effort, once it opens as owner.
func (l *replicationLink) dropRetired(ctx context.Context) {
	if cut, err := engine.DecodeToken(l.base.Grant.Cut); err == nil {
		dropHistory(ctx, l.js, l.base.Namespace, cut.HistoryID)
	}
}

// ownedHistory returns the history this node last published for name as
// its owner, or "" if its binding is a standby's or it has none.
func (c *controller) ownedHistory(name, self string) (history string, err error) {
	s, err := engine.PrepareSQL(c.db, "SELECT binding FROM replication_work WHERE namespace=?", name)
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil || step == zova.StepDone {
		return "", err
	}
	data, ok, err := s.ColumnText(0)
	if err != nil || !ok {
		return "", err
	}
	var b localBinding
	if err = json.Unmarshal([]byte(data), &b); err != nil {
		return "", err
	}
	if b.Owner != self {
		return "", nil
	}
	return b.History, nil
}

func (l *replicationLink) dropForeign(ctx context.Context, err error) error {
	if !errors.Is(err, transfer.ErrForeignFragment) {
		return err
	}
	if e := l.js.DeleteStream(ctx, l.envelopes().StreamName()); e != nil && !errors.Is(e, jetstream.ErrStreamNotFound) {
		return errors.Join(err, e)
	}
	return fmt.Errorf("%w; deleted the envelope stream to rebuild it", err)
}

func (l *replicationLink) beginRefresh(ctx context.Context, reset bool) error {
	boot, err := l.base.EnvelopeStream(ctx, l.js)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		data, e := json.Marshal(l.binding)
		if e != nil {
			return e
		}
		boot, err = l.provision(ctx, l.base, string(data))
	}
	if err != nil {
		return err
	}
	var current replicationBinding
	if json.Unmarshal([]byte(boot.CachedInfo().Config.Description), &current) != nil || current != l.binding {
		return jlite.ErrStreamIdentity
	}
	tmp, err := os.MkdirTemp(filepath.Dir(l.path), ".export-")
	if err != nil {
		return err
	}
	defer func() {
		if l.refresh == nil {
			_ = os.RemoveAll(tmp)
		}
	}()
	next := l.binding
	next.Alternate = !next.Alternate
	next.Start = boot.CachedInfo().State.LastSeq
	// A separate handle lets the writer commit during the online export.
	db, err := zova.Open(l.path)
	if err != nil {
		return err
	}
	l.exports.Lock()
	cut, err := db.ExportBootstrap(filepath.Join(tmp, "data"), next.pin())
	l.exports.Unlock()
	if err = errors.Join(err, db.Close()); err != nil {
		return err
	}
	if cut.HistoryID != next.History || cut.K <= l.number || cut.K >= jlite.MaxSequence {
		return jlite.ErrIdentityMismatch
	}
	next.Cut = cut.K
	if err = engine.SyncDir(tmp); err != nil {
		return err
	}
	if err = engine.SyncDir(filepath.Dir(tmp)); err != nil {
		return err
	}
	work := refreshWork{Next: next, Dir: filepath.Base(tmp), Reset: reset}
	data, err := json.Marshal(work)
	if err != nil {
		return err
	}
	if err = engine.ExecuteSQL(l.ctl.db, "INSERT INTO bootstrap_refresh VALUES(?,?)", l.base.Namespace, string(data)); err != nil {
		return err
	}
	l.refresh = &work
	return nil
}

func (l *replicationLink) finishRefresh(ctx context.Context, n *Node) error {
	work := l.refresh
	next := work.Next
	if l.auth != nil {
		// The export ships state through its cut. Confirm it first.
		err := l.auth.confirm(ctx, n.writer, next.Cut)
		n.noteAuthority()
		if err != nil {
			return err
		}
	}
	id := l.base
	id.Number = next.Cut
	var stream jetstream.Stream
	var cursor uint64
	var err error
	if work.Reset {
		// The intent and its nonce predate creation. A replacement made by
		// anyone else cannot match this controller's pending operation.
		stream, err = l.provision(ctx, l.envelopes(), "recovery:"+work.Dir)
		if err != nil {
			return err
		}
		if stream.CachedInfo().State.LastSeq != 0 {
			return jlite.ErrStreamIdentity
		}
		next.Created = stream.CachedInfo().Created.UTC().Format(time.RFC3339Nano)
	} else {
		stream, err = l.stream(ctx)
		if err != nil {
			return err
		}
		cursor, err = l.ctl.publicationPosition(l.envelopes(), l.binding.Created)
		if err != nil {
			return err
		}
		// Every envelope through the cut is published, so a later message
		// is not this owner's.
		if last := stream.CachedInfo().State.LastSeq; last > cursor && l.number == next.Cut {
			return transfer.ErrForeignFragment
		} else if last != cursor || !work.Bridge && l.number != next.Cut {
			return jlite.ErrStreamIdentity
		}
	}
	next.Cursor = cursor
	if work.Reset || work.Bridge {
		next.SkippedThrough = next.Cut
	}
	boot, err := id.EnvelopeStream(ctx, l.js)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		// No fragments survived. Persist the new upload offset before recreating.
		if next.Start != 0 {
			retry := *work
			retry.Next.Start = 0
			return l.changeRefresh(retry)
		}
		previous, e := json.Marshal(l.binding)
		if e != nil {
			return e
		}
		boot, err = l.provision(ctx, id, string(previous))
	}
	if err != nil {
		return err
	}
	cfg := boot.CachedInfo().Config
	var current replicationBinding
	if json.Unmarshal([]byte(cfg.Description), &current) != nil || current != l.binding && current != next {
		return jlite.ErrStreamIdentity
	}
	tmp := filepath.Join(filepath.Dir(l.path), work.Dir)
	end, err := id.PublishBootstrap(ctx, l.js, boot, next.Start, filepath.Join(tmp, "data"), tmp)
	if err != nil {
		return err
	}
	verified, err := id.Fetch(ctx, boot, next.Start, io.Discard, math.MaxInt64)
	if err != nil || verified != end {
		return errors.Join(err, transfer.ErrTransfer)
	}
	data, err := json.Marshal(next)
	if err != nil {
		return err
	}
	if current != next {
		cfg.Description = string(data)
		boot, err = l.js.UpdateStream(ctx, cfg)
		if err != nil {
			return err
		}
	}
	// A retry can observe any prefix of these steps. Never remove a frame
	// beyond the exact broker cursor covered by the advertised export.
	if work.Reset || work.Bridge {
		if err = engine.ExecuteSQL(l.ctl.db, "UPDATE publication_progress SET created=?,envelope=?,cursor=? WHERE subject=?", next.Created, int64(next.Cut), int64(cursor), l.envelopes().Subject()); err != nil {
			return err
		}
	}
	if err = engine.ExecuteSQL(l.ctl.db, "UPDATE replication_work SET binding=? WHERE namespace=?", string(data), id.Namespace); err != nil {
		return err
	}
	if cursor != 0 {
		if err = stream.Purge(ctx, jetstream.WithPurgeSequence(cursor+1)); err != nil {
			return err
		}
	}
	if err = boot.Purge(ctx, jetstream.WithPurgeSequence(next.Start+1)); err != nil {
		return err
	}
	if err = l.releasePins(n.writer, next); err != nil {
		return err
	}
	if err = engine.ExecuteSQL(l.ctl.db, "DELETE FROM bootstrap_refresh WHERE namespace=?", id.Namespace); err != nil {
		return err
	}
	l.binding, l.base, l.refresh, l.number = next, id, nil, next.Cut

	n.mu.Lock()
	l.refreshRequested = false
	n.status.BootstrapCut = next.Cut
	n.mu.Unlock()
	return os.RemoveAll(tmp)
}

func (l *replicationLink) releasePins(w *engine.Writer, next replicationBinding) error {
	old := next
	old.Alternate = !next.Alternate
	return w.Locked(func(db *zova.DB) error {
		for _, node := range l.replicas {
			if a, ok := l.acks[node]; ok && a.Received >= next.Cut {
				continue
			}
			// The replacement bootstrap now covers the expired registration.
			if err := db.ForgetStandby(registration(node)); err != nil {
				return err
			}
			delete(l.acks, node)
		}
		return db.ForgetStandby(old.pin())
	})
}

// Persist a changed recovery plan before touching either transport stream.
func (l *replicationLink) changeRefresh(work refreshWork) error {
	data, err := json.Marshal(work)
	if err != nil {
		return err
	}
	if err = engine.ExecuteSQL(l.ctl.db, "UPDATE bootstrap_refresh SET work=? WHERE namespace=?", string(data), l.base.Namespace); err != nil {
		return err
	}
	l.refresh = &work
	return nil
}
