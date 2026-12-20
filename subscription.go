package jlite

import (
	"errors"
	"time"
)

// ErrNoChange reports that no change batch arrived before the deadline.
var ErrNoChange = errors.New("no change batch")

// SubscribeOptions name one durable subscription to a table's changes.
// Table "" selects the keyed records. Inactive removes the subscription
// after it was unused that long; zero keeps it until Unsubscribe.
type SubscribeOptions struct {
	Namespace string
	Table     string
	Name      string
	Inactive  time.Duration
}
