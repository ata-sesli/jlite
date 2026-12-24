package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/transfer"
)

func (l *replicationLink) openSource(ctx context.Context, w *engine.Writer, path string, found bool) error {
	state, err := w.State()
	if err != nil {
		return err
	}
	if found || l.base.Grant != nil {
		status, err := wStatus(w)
		if err != nil {
			return err
		}
		if !status.Enabled || status.Invalidated || found && (status.HistoryID != l.base.History || state.DatabaseID != l.binding.Database) {
			return jlite.ErrIdentityMismatch
		}
		if g := l.base.Grant; g != nil && (status.HistoryID != g.History || state.DatabaseID != g.Database) {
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
		l.auth.history = l.base.History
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
	k, published, err := engine.SelectInt(l.ctl.db, "SELECT envelope FROM publication_progress WHERE subject=? AND created=?", l.envelopes().Subject(), l.binding.Created)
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
	if cursor > stream.CachedInfo().State.LastSeq || l.number < l.base.Number {
		return jlite.ErrStreamIdentity
	}
	return nil
}

func (l *replicationLink) provision(ctx context.Context, id transfer.ID, description string) (jetstream.Stream, error) {
	stream, err := l.js.Stream(ctx, id.StreamName())
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		stream, err = l.js.CreateStream(ctx, jetstream.StreamConfig{Name: id.StreamName(), Subjects: []string{id.Subject()}, Description: description, Storage: jetstream.FileStorage, Replicas: id.StreamReplicas(), MaxBytes: streamLimit, Discard: jetstream.DiscardNew, MaxMsgSize: transfer.Chunk + 4096, RePublish: transfer.Republish(id.Subject())})
	}
	if err != nil {
		return nil, err
	}
	if stream.CachedInfo().Config.Description != description {
		return nil, jlite.ErrStreamIdentity
	}
	return id.EnvelopeStream(ctx, l.js)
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
	l.base.History, l.base.Number = cut.HistoryID, cut.K
	if g := l.base.Grant; g != nil && cut.HistoryID != g.History {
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
	if _, err = l.base.PublishBootstrap(ctx, l.js, boot, 0, filepath.Join(tmp, "data"), filepath.Dir(path)); err != nil {
		return err
	}
	if err = engine.ExecuteSQL(l.ctl.db, "UPDATE replication_work SET pending_export='' WHERE namespace=?", l.base.Namespace); err != nil {
		return err
	}
	l.pending = ""
	return os.RemoveAll(tmp)
}

// unpublished reports a commit whose envelope is not yet published. The
// producer may not have cut it yet.
func (n *Node) unpublished() bool {
	token, err := n.writer.Token()
	if err != nil {
		return false
	}
	committed, err := engine.DecodeToken(token)
	return err == nil && committed.HistoryID == n.link.base.History && committed.K > n.link.number
}

// restartProducer replaces the producer, whose handle otherwise keeps a claim
// on the file of a store unbound while main's log could not be copied. If
// that fails, the loop tries again. It does nothing on a closed link.
func (l *replicationLink) restartProducer() error {
	l.producerMu.Lock()
	defer l.producerMu.Unlock()
	if l.producer == nil {
		return nil
	}
	_ = l.producer.close()
	replacement, err := runNativeProducer(l.path)
	if err != nil {
		return err
	}
	l.producer = replacement
	return nil
}

func (n *Node) publishNext(ctx context.Context) (bool, error) {
	l := n.link
	l.producerMu.Lock()
	ended := l.producer.done
	l.producerMu.Unlock()
	select {
	case <-ended:
		status, err := wStatus(n.writer)
		if err != nil {
			return false, err
		}
		if status.Invalidated || status.HistoryID != l.base.History {
			return false, jlite.ErrIdentityMismatch
		}
		err = l.restartProducer()
		return err == nil, err
	default:
	}
	w := n.writer
	id := l.envelopes()
	var pos zova.ReplicationPosition
	var data []byte
	err := w.Locked(func(db *zova.DB) (err error) {
		pos, err = db.HistoryPosition()
		if err == nil && (pos.HistoryID != id.History || pos.K < l.number) {
			err = jlite.ErrIdentityMismatch
		}
		if err == nil && pos.K >= id.Number {
			data, err = db.ReadEnvelope(id.History, id.Number)
		}
		return err
	})
	if err != nil || pos.K < id.Number {
		return false, err
	}
	if l.auth != nil {
		err = l.auth.confirm(ctx, w, id.Number)
		n.noteAuthority()
		if err != nil {
			return false, err
		}
	}
	if err = l.ctl.publishEnvelope(ctx, l.js, id, data, envelopeLimit); err != nil {
		return false, err
	}
	l.number = id.Number
	return pos.K > l.number, nil
}
