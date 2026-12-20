package jlite

import (
	"errors"
)

var (
	ErrNotStandby  = errors.New("local node is not a standby")
	ErrNodeClosed  = errors.New("node is closed")
	ErrNodeBlocked = errors.New("namespace is blocked")
	ErrNotApplied  = errors.New("local state has not reached the requested sequence")
)

// Ready describes the local database only.
type NodeStatus struct {
	Draining bool `json:",omitempty"`
	// SchemaVersion is the namespace's schema version as this node holds it.
	SchemaVersion      uint64 `json:",omitempty"`
	OwnershipEpoch     uint64
	PlacementError     string `json:",omitempty"`
	AssignmentRevision uint64 `json:",omitempty"`
	RequestEpoch       uint64
	Standbys           []StandbyProgress `json:",omitempty"`
	SkippedThrough     uint64            `json:",omitempty"`
	NodeID             string
	Namespace          string
	Role               string
	DatabaseID         string
	LocalSequence      uint64
	PendingOperations  int
	PendingBytes       int
	Ready              bool
	Closing            bool
	BootstrapCut       uint64
	RetainedBytes      uint64
	CopyLagBytes       uint64
	HistoryID          string
	// HistoryHead is the owner's last commit durable in its replication
	// history.
	HistoryHead uint64 `json:",omitempty"`
	Published   uint64
	// Confirmed is the last local commit the owner made authoritative.
	Confirmed uint64 `json:",omitempty"`
	// Revoked reports that this owner can no longer confirm commits.
	Revoked   bool `json:",omitempty"`
	Received  uint64
	Applied   uint64
	LastError string
	Blocked   string
	// Tracking reports the owner's tracked tables.
	Tracking []TrackingProgress `json:",omitempty"`
	// Stores reports each store's request ledger. A store write carries
	// its store's request epoch, not RequestEpoch.
	Stores []StoreProgress `json:",omitempty"`
	// DiskBytes is the size of the namespace's database set: main, stores,
	// their WAL files and its replication history. FreeBytes is what its
	// file system has left for this process.
	DiskBytes uint64 `json:",omitempty"`
	FreeBytes uint64 `json:",omitempty"`
	// TransportBytes is the owner's JetStream backlog: its replication and
	// bootstrap streams, sampled about once a second.
	TransportBytes uint64 `json:",omitempty"`
}
