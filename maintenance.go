package jlite

import (
	"errors"
)

var (
	// ErrIndexConflict rejects an index whose name has another definition,
	// a build this runtime is already running, or a build that must be
	// cancelled first.
	ErrIndexConflict = errors.New("index conflict")
	// ErrIndexDuplicate refuses a unique index over duplicate keys. Nothing
	// of the build is left.
	ErrIndexDuplicate = errors.New("duplicate key for unique index")
	// ErrIndexCancelled reports a build that a cancellation removed.
	ErrIndexCancelled = errors.New("index build cancelled")
)

// IndexSpec declares a secondary index on a declared table.
type IndexSpec struct {
	Name    string   `json:"name"`
	Table   string   `json:"table"`
	Columns []string `json:"columns"`
	Unique  bool     `json:"unique,omitempty"`
}

// IndexStatus describes one index of a declared table, or one unfinished
// build. SQL is the statement the index has once complete.
type IndexStatus struct {
	Name   string `json:"name"`
	Table  string `json:"table"`
	SQL    string `json:"sql"`
	Unique bool   `json:"unique,omitempty"`
	// State is complete, or an unfinished build's state: incomplete,
	// awaiting_validation, declared, cancel_interrupted, index_missing or
	// index_changed.
	State string `json:"state"`
	// Batches counts the build's committed batches over every execution.
	Batches int64 `json:"batches,omitempty"`
	// Progress is set while this runtime runs the build.
	Progress *IndexProgress `json:"progress,omitempty"`
}

// IndexProgress is what only the running execution knows. Done of Total
// entries of the current snapshot run are appended.
type IndexProgress struct {
	Phase      string `json:"phase"`
	Done       uint64 `json:"done"`
	Total      uint64 `json:"total"`
	Batches    uint64 `json:"batches"`
	Cancelling bool   `json:"cancelling,omitempty"`
}

// BackupResult reports what a backup holds: the main request sequence and
// each store's, at the backup's snapshot. When every store of the
// namespace is named default, Zova copies the stores into the backup's main
// file without their request ledgers, and Stores is empty.
type BackupResult struct {
	Sequence uint64          `json:"sequence"`
	Stores   []StoreProgress `json:"stores,omitempty"`
}
