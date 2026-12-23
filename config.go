package jlite

import (
	"errors"
	"fmt"
	"maps"
	"net"
	"path/filepath"
	"slices"
	"strconv"
	"time"
)

var (
	ErrReplicationUnavailable = errors.New("replication and managed placement require a runtime with authenticated JetStream options")
	ErrInvalidConfig          = errors.New("invalid configuration")
	ErrUnknownNamespace       = errors.New("unknown namespace")
	ErrNotOwner               = errors.New("local node is not the namespace owner")
	ErrNotAssigned            = errors.New("local node is not assigned to the namespace")
)

// Limits bounds record sizes, requests, and writer batches.
// A batch takes the writes queued while the previous one committed. A
// positive BatchWait also waits that long for more; it bounds collection
// time, not end-to-end latency.
type Limits struct {
	MaxKeyBytes        int
	MaxValueBytes      int
	MaxRequestBytes    int
	MaxBatchOperations int
	MaxBatchBytes      int
	BatchWait          time.Duration
}

// DefaultLimits returns explicit limits. Zero values are not unlimited.
func DefaultLimits() Limits {
	return Limits{
		MaxKeyBytes: 256, MaxValueBytes: 64 << 10, MaxRequestBytes: 128 << 10,
		MaxBatchOperations: 500, MaxBatchBytes: 1 << 20,
	}
}

func (l Limits) validate() error {
	if l.MaxKeyBytes <= 0 || l.MaxValueBytes <= 0 || l.MaxRequestBytes <= 0 ||
		l.MaxBatchOperations <= 0 ||
		l.MaxBatchBytes < l.MaxRequestBytes || l.BatchWait < 0 {
		return fmt.Errorf("%w: limits must be positive, batch bytes must cover one request", ErrInvalidConfig)
	}
	return nil
}

// Assignment fixes one namespace's owner and its additional read replicas.
// The owner is already a host and must not also appear in Replicas. Stores
// and Tables are fixed when the namespace is created. Tracking is read from
// the owner's local configuration each time it opens the namespace; for one
// that CreateNamespace added, it is part of the placement record.
// Restore, also local, is a backup the owner copies in when it creates the
// namespace; it is ignored once the namespace exists.
type Assignment struct {
	Namespace string          `json:"namespace"`
	Owner     string          `json:"owner"`
	Replicas  []string        `json:"replicas"`
	Policy    NamespacePolicy `json:"policy"`
	Stores    []StoreSpec     `json:"stores,omitempty"`
	Tables    []TableSpec     `json:"tables,omitempty"`
	Tracking  []TrackingSpec  `json:"tracking,omitempty"`
	Restore   string          `json:"restore,omitempty"`
}

// TrackingSpec publishes the net changes of one table. An empty Table means
// the keyed records. Table names a table of the namespace's current schema,
// which ChangeSchema can change; while the schema has no such table, the
// table's tracking status reports it. Past MaxKeys changed keys or MaxBytes of retained
// history, the oldest unpublished changes are dropped and subscribers must
// reinitialize; past twice either budget, writes to the table are refused.
// Zero budgets select 100000 keys and 64 MiB.
type TrackingSpec struct {
	Table    string `json:"table"`
	MaxKeys  uint64 `json:"max_keys,omitempty"`
	MaxBytes uint64 `json:"max_bytes,omitempty"`
}

// NamespacePolicy selects behavior for one namespace. Zero values use
// the prototype's guarantees. Never silently downgrade a requested guarantee.
// ReadFrom selects who serves the reads of a node without a copy: "owner", or
// "any" for a standby too, whose state can be older than an earlier read's
// unless the read carries a commit token. Preset names a combination of the
// other fields; see Normalized.
type NamespacePolicy struct {
	Preset           string `json:"preset,omitempty"`
	RequiredStandbys int    `json:"required_standbys,omitempty"`
	TimeoutMS        int    `json:"timeout_ms,omitempty"`
	Replication      string `json:"replication"`
	Read             string `json:"read"`
	ReadFrom         string `json:"read_from"`
	Write            string `json:"write"`
	Recovery         string `json:"recovery"`
}

// presets are the policies a name can stand for.
var presets = map[string]NamespacePolicy{
	// Reads spread over the standbys and can be old.
	"read-heavy": {Read: "local", ReadFrom: "any", Write: "local"},
	// An acknowledged write is on a second node.
	"balanced": {Read: "local", ReadFrom: "owner", Write: "replicated", RequiredStandbys: 1},
}

// Normalized replaces a preset by the fields it stands for and fills in the
// defaults. A policy whose preset is unknown, or contradicts another field, is
// returned unchanged, and ValidatePolicy refuses it.
func (p NamespacePolicy) Normalized() NamespacePolicy {
	if p.Preset != "" {
		preset, ok := presets[p.Preset]
		if !ok || p.Read != "" && p.Read != preset.Read || p.ReadFrom != "" && p.ReadFrom != preset.ReadFrom ||
			p.Write != "" && p.Write != preset.Write || p.RequiredStandbys != 0 && p.RequiredStandbys != preset.RequiredStandbys {
			return p
		}
		p.Preset, p.Read, p.ReadFrom, p.Write, p.RequiredStandbys = "", preset.Read, preset.ReadFrom, preset.Write, preset.RequiredStandbys
	}
	if p.Replication == "" {
		p.Replication = "owner-standby"
	}
	if p.Read == "" {
		p.Read = "local"
	}
	if p.ReadFrom == "" {
		p.ReadFrom = "owner"
	}
	if p.Write == "" {
		p.Write = "local"
	}
	if p.Recovery == "" {
		p.Recovery = "none"
	}
	return p
}

// ValidatePolicy checks the namespace's durability policy against its
// replicas: every policy but local writes and reads needs a replica.
func (a Assignment) ValidatePolicy() error {
	p := a.Policy.Normalized()
	if p.Preset != "" {
		return fmt.Errorf("%w: preset %q of %q is unknown or contradicts another policy field", ErrInvalidConfig, p.Preset, a.Namespace)
	}
	remote := p.Write == "replicated" || p.Write == "applied"
	if (p.Read == "at_least" || p.Write != "local") && len(a.Replicas) == 0 {
		return fmt.Errorf("%w: %q needs a native replication history", ErrInvalidConfig, a.Namespace)
	}
	if remote && (p.RequiredStandbys < 1 || p.RequiredStandbys > len(a.Replicas)) || !remote && p.RequiredStandbys != 0 {
		return fmt.Errorf("%w: invalid standby requirement for %q", ErrInvalidConfig, a.Namespace)
	}
	if p.TimeoutMS < 0 || p.TimeoutMS > 60000 || p.TimeoutMS > 0 && p.Write == "local" {
		return fmt.Errorf("%w: invalid durability timeout for %q", ErrInvalidConfig, a.Namespace)
	}
	if p.ReadFrom != "owner" && (p.ReadFrom != "any" || p.Read == "owner") {
		return fmt.Errorf("%w: %q cannot read from %q under the %q read policy", ErrInvalidConfig, a.Namespace, p.ReadFrom, p.Read)
	}
	if p.Replication != "owner-standby" || (p.Read != "local" && p.Read != "owner" && p.Read != "at_least") ||
		(!remote && p.Write != "local" && p.Write != "published") || p.Recovery != "none" {
		return fmt.Errorf("%w: unsupported policy for %q: %+v", ErrInvalidConfig, a.Namespace, p)
	}
	return nil
}

// Config describes static assignments or the immutable seed for managed placement.
// Treat a validated Config as immutable while it is in use. There is no ownership
// transfer; deployments must prevent simultaneous instances of one owner.
type Config struct {
	ClusterID string `json:",omitempty"` // Opt in to managed standby placement.
	NodeID    string
	Nodes     []string
	// Addresses is the host:port at which each node's embedded NATS server is
	// reached by the others. It is not part of the cluster's identity, so an
	// address can change.
	Addresses  map[string]string `json:"-"`
	Namespaces []Assignment
	Limits     Limits
}

// Normalized returns a copy of c that shares no slices or maps with it, with
// each policy's defaults filled in.
func (c Config) Normalized() Config {
	c.Nodes = slices.Clone(c.Nodes)
	c.Addresses = maps.Clone(c.Addresses)
	c.Namespaces = slices.Clone(c.Namespaces)
	for i, a := range c.Namespaces {
		c.Namespaces[i].Replicas = slices.Clone(a.Replicas)
		c.Namespaces[i].Policy = a.Policy.Normalized()
		c.Namespaces[i].Stores = slices.Clone(a.Stores)
		c.Namespaces[i].Tables = slices.Clone(a.Tables)
		c.Namespaces[i].Tracking = slices.Clone(a.Tracking)
		for j, t := range a.Tracking {
			if t.MaxKeys == 0 {
				c.Namespaces[i].Tracking[j].MaxKeys = 100000
			}
			if t.MaxBytes == 0 {
				c.Namespaces[i].Tracking[j].MaxBytes = 64 << 20
			}
		}
		for j, t := range a.Tables {
			c.Namespaces[i].Tables[j].Columns = slices.Clone(t.Columns)
			c.Namespaces[i].Tables[j].PrimaryKey = slices.Clone(t.PrimaryKey)
		}
	}
	return c
}

// Validate rejects unknown identities, unsafe subject tokens, duplicate
// assignments, and invalid limits. It does not authenticate NATS publishers.
func (c Config) Validate() error {
	if c.ClusterID != "" && !ValidID(c.ClusterID) {
		return ErrInvalidConfig
	}
	if err := c.Limits.validate(); err != nil {
		return err
	}
	nodes := make(map[string]bool, len(c.Nodes))
	for _, node := range c.Nodes {
		if !ValidID(node) || nodes[node] {
			return fmt.Errorf("%w: invalid or duplicate node %q", ErrInvalidConfig, node)
		}
		nodes[node] = true
	}
	if !nodes[c.NodeID] {
		return fmt.Errorf("%w: local node is unknown", ErrInvalidConfig)
	}
	addresses := make(map[string]bool, len(c.Addresses))
	for node, address := range c.Addresses {
		host, service, err := net.SplitHostPort(address)
		port, e := strconv.ParseUint(service, 10, 16)
		if err != nil || e != nil || host == "" || port == 0 || !nodes[node] || addresses[address] || len(c.Addresses) != len(c.Nodes) {
			return fmt.Errorf("%w: addresses need a distinct host:port for every node, not %q for %q", ErrInvalidConfig, address, node)
		}
		addresses[address] = true
	}
	namespaces := make(map[string]bool, len(c.Namespaces))
	for _, a := range c.Namespaces {
		if !ValidID(a.Namespace) || namespaces[a.Namespace] || !nodes[a.Owner] {
			return fmt.Errorf("%w: invalid namespace, duplicate assignment, or unknown owner for %q", ErrInvalidConfig, a.Namespace)
		}
		namespaces[a.Namespace] = true
		if err := a.ValidatePolicy(); err != nil {
			return err
		}
		if err := a.Schema().Validate(); err != nil {
			return err
		}
		for _, t := range a.Tables {
			if t.From != "" || slices.ContainsFunc(t.Columns, func(c ColumnSpec) bool { return c.From != "" }) {
				return fmt.Errorf("%w: table %q of %q names a former name", ErrInvalidConfig, t.Name, a.Namespace)
			}
		}
		// A tracked table is looked up in the namespace's current schema,
		// which can differ from the configured tables.
		tracked := make(map[string]bool, len(a.Tracking))
		for _, t := range a.Tracking {
			if t.Table != "" && !ValidIdentifier(t.Table, 63) || tracked[t.Table] {
				return fmt.Errorf("%w: tracked table %q is invalid or repeated", ErrInvalidConfig, t.Table)
			}
			tracked[t.Table] = true
		}
		if a.Restore != "" && (!filepath.IsAbs(a.Restore) || filepath.Ext(a.Restore) != ".zova") {
			return fmt.Errorf("%w: restore source of %q must be an absolute .zova path", ErrInvalidConfig, a.Namespace)
		}
		// Two of Zova's 32 registrations protect overlapping exports.
		if len(a.Replicas) > 30 {
			return fmt.Errorf("%w: at most 30 standbys per namespace", ErrInvalidConfig)
		}
		replicas := map[string]bool{a.Owner: true}
		for _, node := range a.Replicas {
			if !nodes[node] || replicas[node] {
				return fmt.Errorf("%w: unknown or duplicate host for %q", ErrInvalidConfig, a.Namespace)
			}
			replicas[node] = true
		}
	}
	return nil
}

// Assignment validates c and returns the namespace's assignment.
func (c Config) Assignment(namespace string) (Assignment, error) {
	if err := c.Validate(); err != nil {
		return Assignment{}, err
	}
	for _, a := range c.Namespaces {
		if a.Namespace == namespace {
			return a, nil
		}
	}
	return Assignment{}, ErrUnknownNamespace
}

// ValidateWrite admits only valid requests addressed to the configured owner.
// Admission does not apply or persist the request.
func (c Config) ValidateWrite(r WriteRequest) error {
	a, err := c.Assignment(r.Namespace)
	if err != nil {
		return err
	}
	if a.Owner != c.NodeID {
		return ErrNotOwner
	}
	if err := r.Validate(c.Limits); err != nil {
		return err
	}
	return a.Schema().CheckMutations(r.Mutations)
}

// ValidateRead admits local reads only on hosts assigned to the namespace.
func (c Config) ValidateRead(r ReadRequest) error {
	a, err := c.Assignment(r.Namespace)
	if err != nil {
		return err
	}
	if !a.Hosts(c.NodeID) {
		return ErrNotAssigned
	}
	if a.Policy.Read == "owner" && c.NodeID != a.Owner {
		return ErrNotOwner
	}
	if a.Policy.Read == "at_least" && r.CommitToken == "" {
		return fmt.Errorf("%w: commit token required", ErrInvalidRequest)
	}
	if r.CommitToken != "" && c.ClusterID == "" && len(a.Replicas) == 0 {
		return ErrObsoleteHistory
	}
	switch {
	case r.Object != "" || r.Offset != 0 || r.Length != 0 || r.Manifest:
		return validateObjectRead(r, c.Limits)
	case r.Collection != "" || len(r.Vector) != 0:
		return validateVectorRead(r, c.Limits)
	case r.Graph != "" || r.Direction != "" || r.Depth != 0 || r.EdgeType != "":
		return validateGraphRead(r, c.Limits)
	case r.Store != "":
		return fmt.Errorf("%w: a store read names an object, collection or graph", ErrInvalidRequest)
	case r.Table != "":
		// The table is checked against the namespace's current schema.
		if r.Key != "" {
			return fmt.Errorf("%w: a row read names a table, not a key", ErrInvalidRequest)
		}
		if r.Limit == 0 {
			if len(r.PrimaryKey) == 0 || r.isQuery() {
				return fmt.Errorf("%w: a row read needs its key, a query a limit", ErrInvalidRequest)
			}
			return nil
		}
		if len(r.PrimaryKey) != 0 || r.Limit < 0 || r.Limit > MaxQueryRows {
			return fmt.Errorf("%w: a query takes Where, Range, OrderBy, After and a limit of 1 to %d rows", ErrInvalidRequest, MaxQueryRows)
		}
		for name, b := range r.Range {
			if !ValidIdentifier(name, 63) || len(b.From) == 0 && len(b.To) == 0 || isNull(b.From) || isNull(b.To) {
				return fmt.Errorf("%w: range of %q needs a non-null from or to", ErrInvalidRequest, name)
			}
		}
		if r.OrderBy != "" && !ValidIdentifier(r.OrderBy, 63) {
			return fmt.Errorf("%w: invalid order column %q", ErrInvalidRequest, r.OrderBy)
		}
		return nil
	}
	if len(r.PrimaryKey) != 0 || r.isQuery() || r.Limit != 0 {
		return fmt.Errorf("%w: key columns and queries need a table", ErrInvalidRequest)
	}
	return validateKey(r.Key, c.Limits)
}

func validateObjectRead(r ReadRequest, l Limits) error {
	_, ok := ParseContentID(r.Object)
	ok = ok && (r.Store == "" || ValidIdentifier(r.Store, 32))
	ok = ok && r.Collection == "" && len(r.Vector) == 0 && r.Graph == "" && r.Direction == "" && r.Depth == 0 && r.EdgeType == ""
	if !ok || r.Table != "" || r.Key != "" || len(r.PrimaryKey) != 0 || r.isQuery() || r.Limit != 0 ||
		r.Length < 0 || r.Length > l.MaxValueBytes || r.Manifest && (r.Offset != 0 || r.Length != 0) {
		return fmt.Errorf("%w: an object read needs a hex object id and a bounded range", ErrInvalidRequest)
	}
	return nil
}

// Hosts reports whether node owns or replicates the namespace.
func (a Assignment) Hosts(node string) bool {
	if node == a.Owner {
		return true
	}
	for _, replica := range a.Replicas {
		if node == replica {
			return true
		}
	}
	return false
}

// ValidID reports whether id is a valid node, request or stream ID: 1 to 128
// ASCII letters and digits, with -, _ and : allowed after the first.
func ValidID(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for i := range len(id) {
		b := id[i]
		alnum := b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9'
		if !alnum && (i == 0 || b != '-' && b != '_' && b != ':') {
			return false
		}
	}
	return true
}
