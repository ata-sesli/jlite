package cluster

import (
	"context"
	"errors"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
)

// The caller owns the source exclusively during setup and stops the producer
// before closing the database. Enabling replication persists across restarts.
type nativeProducer struct {
	producer *zova.Producer
	done     chan struct{}
	err      error
}

const (
	copyLagBudget = 128 << 20
	historyBudget = 512 << 20
)

func startNativeProducer(db *zova.DB, path string) (*nativeProducer, error) {
	options := zova.ReplicationOptions{Policy: zova.ReplicationPolicyBackpressure, CopyLagLimitBytes: copyLagBudget, RetentionLimitBytes: historyBudget}
	if err := db.EnableReplication(options); err != nil {
		return nil, err
	}
	if err := db.SetReplicationOptions(options); err != nil {
		return nil, err
	}
	return runNativeProducer(path)
}

func runNativeProducer(path string) (*nativeProducer, error) {
	p, err := zova.OpenProducer(path, zova.ProducerOptions{})
	if err != nil {
		return nil, err
	}
	run := &nativeProducer{producer: p, done: make(chan struct{})}
	go func() {
		run.err = p.Run()
		close(run.done)
	}()
	return run, nil
}

func (run *nativeProducer) close() error {
	run.producer.Stop()
	<-run.done
	return errors.Join(run.err, run.producer.Close())
}

// receiveThrough copies a finite prefix in process. Resume from Zova's durable
// received position even when application is still behind.
func receiveThrough(ctx context.Context, db *zova.DB, standby *zova.Standby, end zova.ReplicationPosition) error {
	pos, err := standby.Positions()
	if err != nil {
		return err
	}
	if pos.Received.HistoryID != end.HistoryID {
		return jlite.ErrIdentityMismatch
	}
	for k := pos.Received.K; k < end.K; k++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		envelope, err := db.ReadEnvelope(end.HistoryID, k+1)
		if err != nil {
			return err
		}
		if err := standby.Receive(envelope); err != nil {
			return err
		}
	}
	return nil
}
