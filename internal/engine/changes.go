package engine

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"

	zova "github.com/ata-sesli/zova/bindings/go/v2"
	"jlite"
)

const (
	// ChangesMaxBytes bounds one message of the change stream.
	ChangesMaxBytes = 1 << 20
	// TrackingConsumer is the owner's native consumer of a tracked table.
	TrackingConsumer = "jlite"
	recordsTable     = "jlite_records"
)

// ErrTrackingPaused defers a native tracking write the writer cannot take now.
var ErrTrackingPaused = errors.New("tracking writes paused")

// NativeTable names the table Zova tracks for table: the records table when
// table is empty.
func NativeTable(table string) string {
	if table == "" {
		return recordsTable
	}
	return table
}

func changeEntry(table string, t jlite.TableSpec, columns []string, e zova.TrackingEntry) (jlite.ChangeEntry, error) {
	c := jlite.ChangeEntry{Revision: e.Revision, Deleted: e.RowState == zova.TrackingRowDeleted}
	if e.RowState != zova.TrackingRowDeleted && e.RowState != zova.TrackingRowPresent {
		return c, jlite.ErrIdentityMismatch
	}
	if table == "" {
		if len(e.Key) != 1 {
			return c, jlite.ErrIdentityMismatch
		}
		key, ok := e.Key[0].(string)
		if !ok {
			return c, jlite.ErrIdentityMismatch
		}
		c.Key = key
		if !c.Deleted {
			for i, name := range columns {
				if name == "value" {
					v, ok := e.Row[i].([]byte)
					if !ok {
						return c, jlite.ErrIdentityMismatch
					}
					c.Value = v
				}
			}
		}
		return c, nil
	}
	if len(e.Key) != len(t.PrimaryKey) {
		return c, jlite.ErrIdentityMismatch
	}
	c.PrimaryKey = make(map[string]json.RawMessage, len(t.PrimaryKey))
	for i, name := range t.PrimaryKey {
		col, _ := t.Column(name)
		cell, err := cellJSON(col, e.Key[i])
		if err != nil {
			return c, err
		}
		c.PrimaryKey[name] = cell
	}
	if c.Deleted {
		return c, nil
	}
	c.Row = make(map[string]json.RawMessage, len(columns))
	for i, name := range columns {
		col, ok := t.Column(name)
		if !ok {
			return c, jlite.ErrIdentityMismatch
		}
		cell, err := cellJSON(col, e.Row[i])
		if err != nil {
			return c, err
		}
		c.Row[name] = cell
	}
	return c, nil
}

// cellJSON encodes a native value as a Mutation.Row cell of its column.
func cellJSON(c jlite.ColumnSpec, v any) (json.RawMessage, error) {
	if v == nil {
		return json.RawMessage("null"), nil
	}
	switch c.Type {
	case "integer":
		if i, ok := v.(int64); ok {
			return json.RawMessage(strconv.FormatInt(i, 10)), nil
		}
	case "real":
		switch f := v.(type) {
		case float64:
			if !math.IsInf(f, 0) && !math.IsNaN(f) {
				return json.Marshal(f)
			}
		case int64:
			return json.Marshal(float64(f))
		}
	case "text":
		if s, ok := v.(string); ok {
			return json.Marshal(s)
		}
	case "blob":
		if b, ok := v.([]byte); ok {
			return json.RawMessage(`"` + base64.StdEncoding.EncodeToString(b) + `"`), nil
		}
	}
	return nil, fmt.Errorf("%w: column %q holds %T", jlite.ErrIdentityMismatch, c.Name, v)
}
