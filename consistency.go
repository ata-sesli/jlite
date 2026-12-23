package jlite

import (
	"errors"
)

// RequestWindow is part of the on-disk request identity contract. Each epoch
// admits at most this many writes. Once a row is pruned its epoch is closed.
const RequestWindow = 65536

var (
	ErrRequestEpoch      = errors.New("request epoch expired or not yet open")
	ErrObsoleteHistory   = errors.New("commit token belongs to an obsolete or different history")
	ErrTokenUnavailable  = errors.New("local commit succeeded but its commit token is unavailable")
	ErrDurabilityTimeout = errors.New("local commit succeeded but requested durability was not confirmed in time")
	ErrPublicationGap    = errors.New("bootstrap recovery skipped the requested envelope")
	// ErrSnapshotConflict reports a ReadSnapshot whose namespaces kept
	// changing until its deadline.
	ErrSnapshotConflict = errors.New("no moment found at which every namespace read was current")
)

// StandbyProgress is the latest validated native report for one assigned node.
type StandbyProgress struct {
	Identity          string `json:",omitempty"`
	NodeID            string
	Received, Applied uint64
}
