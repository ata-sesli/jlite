package jlite

import (
	"errors"
)

// ErrSchemaConflict rejects a schema change the namespace cannot take: a
// change of stores, an ambiguous rename, an unfinished index build on a
// changed table, or rows that do not fit the new tables.
var ErrSchemaConflict = errors.New("schema change conflicts with the namespace")

// Schema is a namespace's relational schema and its bound stores. Version
// counts the changes since the namespace was created with the tables of its
// configuration, which hold version 0.
type Schema struct {
	Stores  []StoreSpec `json:"stores,omitempty"`
	Tables  []TableSpec `json:"tables,omitempty"`
	Version uint64      `json:"version,omitempty"`
}

// SchemaResult reports a schema change: the version now in force and, when
// the call changed a replicated namespace's schema, the commit that did,
// with its confirmation and acknowledgement as for a write.
type SchemaResult struct {
	Version      uint64
	CommitToken  string `json:",omitempty"`
	Confirmed    bool   `json:",omitempty"`
	Acknowledged string `json:",omitempty"`
}
