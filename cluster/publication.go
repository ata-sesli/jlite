package cluster

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
	"jlite/internal/engine"
	"jlite/internal/transfer"
)

func (c *controller) publicationEpoch(id transfer.ID) uint64 {
	if g := id.Grant; g != nil {
		if g.Node != id.Owner || g.History != id.History || g.Identity != c.identity || c.identity == "" {
			return 0
		}
		return g.Epoch
	}
	if c.identity != "" {
		return c.registrationEpoch
	}
	return jlite.OwnershipEpoch
}

// bindPublication seeds an empty envelope stream from a source export. The
// first message cannot establish its own baseline or reset an existing one.
func (c *controller) bindPublication(ctx context.Context, js jetstream.JetStream, id transfer.ID) error {
	if _, err := id.Prefix(); err != nil || !id.Bootstrap || id.Epoch != c.publicationEpoch(id) || id.Number >= jlite.MaxSequence {
		return transfer.ErrTransfer
	}
	id.Bootstrap = false
	stream, err := id.EnvelopeStream(ctx, js)
	if err != nil {
		return err
	}
	info := stream.CachedInfo()
	if info.State.LastSeq != 0 {
		return jlite.ErrStreamIdentity
	}
	created := info.Created.UTC().Format(time.RFC3339Nano)
	err = engine.ExecuteSQL(c.db, `INSERT OR IGNORE INTO publication_progress
 SELECT ?,?,?,?,0 FROM namespace_work w JOIN controller c ON w.revision=c.revision
 WHERE w.namespace=? AND w.owner=c.node AND c.node=?`, id.Subject(), created, fmt.Sprint(id.Epoch), int64(id.Number), id.Namespace, id.Owner)
	if err != nil {
		return err
	}
	id.Number++
	_, err = c.publicationPosition(id, created)
	return err
}

// publishEnvelope is the controller-side handoff for a single source history.
// A caller serializes publication per namespace. Never record a broker ack as
// native standby receipt. A new history gets its own stream and checkpoint.
func (c *controller) publishEnvelope(ctx context.Context, js jetstream.JetStream, id transfer.ID, payload []byte, limit int64) error {
	if _, err := id.Prefix(); err != nil || id.Bootstrap || id.Epoch != c.publicationEpoch(id) || id.Number > jlite.MaxSequence || limit <= 0 || int64(len(payload)) > limit {
		return transfer.ErrTransfer
	}
	stream, err := id.EnvelopeStream(ctx, js)
	if err != nil {
		return err
	}
	info := stream.CachedInfo()
	created := info.Created.UTC().Format(time.RFC3339Nano)
	previous, err := c.publicationPosition(id, created)
	if err != nil {
		return err
	}
	end, err := id.Publish(ctx, js, stream, previous, bytes.NewReader(payload), limit)
	if err != nil {
		return err
	}
	if end > jlite.MaxSequence {
		return jlite.ErrSequenceGap
	}
	confirmed, err := stream.Info(ctx)
	if err != nil {
		return err
	}
	if !confirmed.Created.Equal(info.Created) || confirmed.State.LastSeq != end {
		return jlite.ErrStreamIdentity
	}
	return engine.ExecuteSQL(c.db, "UPDATE publication_progress SET envelope=?,cursor=? WHERE subject=? AND envelope=?",
		int64(id.Number), int64(end), id.Subject(), int64(id.Number-1))
}

func (c *controller) publicationPosition(id transfer.ID, created string) (cursor uint64, err error) {
	epoch := fmt.Sprint(id.Epoch)
	s, err := engine.PrepareSQL(c.db, `SELECT p.cursor,p.envelope FROM publication_progress p,namespace_work w,controller c
 WHERE p.subject=? AND p.created=? AND p.epoch=? AND w.namespace=? AND w.owner=c.node
 AND c.node=? AND w.revision=c.revision`, id.Subject(), created, epoch, id.Namespace, id.Owner)
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	step, err := s.Step()
	if err != nil {
		return 0, err
	}
	if step != zova.StepRow {
		return 0, jlite.ErrStreamIdentity
	}
	number, err := s.ColumnInt64(1)
	if err != nil || uint64(number) != id.Number-1 {
		return 0, errors.Join(jlite.ErrSequenceGap, err)
	}
	position, err := s.ColumnInt64(0)
	return uint64(position), err
}
