package testkit

import (
	"encoding/json"

	"jlite"
)

// Config places project:alpha on owner with one replica, on three nodes.
func Config() jlite.Config {
	return jlite.Config{
		NodeID: "owner", Nodes: []string{"owner", "replica", "other"},
		Namespaces: []jlite.Assignment{{Namespace: "project:alpha", Owner: "owner", Replicas: []string{"replica"}}},
		Limits:     jlite.DefaultLimits(),
	}
}

// LocalConfig is Config without the replica.
func LocalConfig() jlite.Config {
	c := Config()
	c.Namespaces[0].Replicas = nil
	return c
}

// SchemaConfig is LocalConfig with a users table, the default vector store
// and the media object store.
func SchemaConfig() jlite.Config {
	c := LocalConfig()
	c.Namespaces[0].Stores = []jlite.StoreSpec{{Role: "vector", Name: "default"}, {Role: "object", Name: "media"}}
	c.Namespaces[0].Tables = []jlite.TableSpec{{
		Name: "users",
		Columns: []jlite.ColumnSpec{
			{Name: "id", Type: "integer"}, {Name: "name", Type: "text", NotNull: true},
			{Name: "score", Type: "real"}, {Name: "avatar", Type: "blob"},
		},
		PrimaryKey: []string{"id"},
	}}
	return c
}

// Row converts cells of JSON text to a mutation row.
func Row(cells map[string]string) map[string]json.RawMessage {
	out := make(map[string]json.RawMessage, len(cells))
	for k, v := range cells {
		out[k] = json.RawMessage(v)
	}
	return out
}

// RowWrite is a write of ms to project:alpha.
func RowWrite(id string, ms ...jlite.Mutation) jlite.WriteRequest {
	return jlite.WriteRequest{RequestID: id, Namespace: "project:alpha", Mutations: ms}
}

// Write puts one key in project:alpha.
func Write() jlite.WriteRequest {
	return jlite.WriteRequest{RequestID: "req-1", Namespace: "project:alpha", Mutations: []jlite.Mutation{{Operation: jlite.Put, Key: "document", Value: []byte{0, 255, 1}}}}
}
