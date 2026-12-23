package cluster

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"

	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"jlite"
)

// Subscription delivers the change batches of one table in order, one
// unacknowledged batch at a time. An unacknowledged batch is delivered
// again after Next is called past its acknowledgement deadline.
type Subscription struct {
	opts     jlite.SubscribeOptions
	consumer jetstream.Consumer

	mu      sync.Mutex
	last    uint64
	fresh   bool
	pending jetstream.Msg
}

const subscriptionAckWait = 30 * time.Second

func subscriptionName(o jlite.SubscribeOptions) string {
	sum := sha256.Sum256([]byte(o.Namespace + "\x00" + o.Table + "\x00" + o.Name))
	return "JLITE_SUB_" + hex.EncodeToString(sum[:12])
}

func (r *Runtime) checkSubscription(ctx context.Context, o jlite.SubscribeOptions) error {
	if o.Name == "" || o.Inactive < 0 {
		return fmt.Errorf("%w: subscription name is required", jlite.ErrInvalidRequest)
	}
	if err := r.known(ctx, o.Namespace); err != nil {
		return err
	}
	// The table can come and go with schema changes; batches name it.
	if o.Table != "" && !jlite.ValidIdentifier(o.Table, 63) {
		return fmt.Errorf("%w: invalid table %q", jlite.ErrInvalidRequest, o.Table)
	}
	return nil
}

// Subscribe opens the durable subscription, creating it at the oldest
// retained batch. Its first batch asks for a reset unless it resumes
// after an acknowledged batch.
func (r *Runtime) Subscribe(ctx context.Context, o jlite.SubscribeOptions) (*Subscription, error) {
	if r.cluster == nil {
		return nil, jlite.ErrStaticPlacement
	}
	if err := r.checkSubscription(ctx, o); err != nil {
		return nil, err
	}
	_, s, err := r.changes(ctx)
	if err != nil {
		return nil, err
	}
	name := subscriptionName(o)
	c, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{Durable: name, FilterSubject: changesSubject(o.Namespace, o.Table),
		AckPolicy: jetstream.AckExplicitPolicy, DeliverPolicy: jetstream.DeliverAllPolicy, MaxAckPending: 1,
		AckWait: subscriptionAckWait, InactiveThreshold: o.Inactive, Description: o.Namespace + "/" + o.Table + "/" + o.Name})
	if err != nil {
		return nil, err
	}
	info, err := c.Info(ctx)
	if err != nil {
		return nil, err
	}
	return &Subscription{opts: o, consumer: c, last: info.AckFloor.Stream, fresh: info.AckFloor.Consumer == 0}, nil
}

// Unsubscribe removes a durable subscription.
func (r *Runtime) Unsubscribe(ctx context.Context, o jlite.SubscribeOptions) error {
	if r.cluster == nil {
		return jlite.ErrStaticPlacement
	}
	if err := r.checkSubscription(ctx, o); err != nil {
		return err
	}
	_, s, err := r.changes(ctx)
	if err != nil {
		return err
	}
	return s.DeleteConsumer(ctx, subscriptionName(o))
}

// Next waits for the next batch. It sets Reset when the publisher reset
// the table, or when batches between the last acknowledged one and this
// one were discarded from the stream.
func (s *Subscription) Next(ctx context.Context) (jlite.ChangeBatch, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	msg, err := s.consumer.Next(jetstream.FetchContext(ctx))
	if err != nil {
		if ctx.Err() != nil || errors.Is(err, nats.ErrTimeout) {
			return jlite.ChangeBatch{}, errors.Join(jlite.ErrNoChange, err)
		}
		return jlite.ChangeBatch{}, err
	}
	meta, err := msg.Metadata()
	if err != nil {
		return jlite.ChangeBatch{}, err
	}
	b, err := decodeBatch(msg.Data(), s.opts.Namespace, s.opts.Table)
	if err != nil {
		// A malformed batch cannot be applied; fail it so it is not redelivered.
		_ = msg.Term()
		return jlite.ChangeBatch{}, err
	}
	b.Sequence = meta.Sequence.Stream
	if s.fresh || b.Previous != s.last {
		b.Reset = true
	}
	s.pending = msg
	return b, nil
}

// Ack records that the batch was applied; the next batch follows it.
func (s *Subscription) Ack(ctx context.Context, b jlite.ChangeBatch) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending == nil {
		return fmt.Errorf("%w: no batch to acknowledge", jlite.ErrInvalidRequest)
	}
	meta, err := s.pending.Metadata()
	if err != nil {
		return err
	}
	if meta.Sequence.Stream != b.Sequence {
		return fmt.Errorf("%w: batch %d is not the delivered batch", jlite.ErrInvalidRequest, b.Sequence)
	}
	if err := s.pending.DoubleAck(ctx); err != nil {
		return err
	}
	s.last, s.fresh, s.pending = b.Sequence, false, nil
	return nil
}
