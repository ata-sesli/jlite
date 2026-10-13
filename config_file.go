package jlite

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"time"
)

type configFile struct {
	Nodes      []string `json:"nodes"`
	Namespaces []struct {
		Namespace string   `json:"namespace"`
		Owner     string   `json:"owner"`
		Replicas  []string `json:"replicas"`
	} `json:"namespaces"`
	Limits struct {
		MaxKeyBytes        *int    `json:"max_key_bytes"`
		MaxValueBytes      *int    `json:"max_value_bytes"`
		MaxChangeBytes     *int    `json:"max_change_bytes"`
		MaxBatchOperations *int    `json:"max_batch_operations"`
		MaxBatchBytes      *int    `json:"max_batch_bytes"`
		BatchWait          *string `json:"batch_wait"`
	} `json:"limits"`
}

// ParseConfig decodes the shared cluster file from one node's viewpoint. The
// same file serves every node; omitted limits take DefaultLimits. Unknown
// fields and trailing data are rejected. An empty node returns the cluster view
// unvalidated, for tools that are not nodes; set NodeID and Validate before use.
func ParseConfig(data []byte, node string) (Config, error) {
	var f configFile
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&f); err != nil {
		return Config{}, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	if _, err := decoder.Token(); err != io.EOF {
		return Config{}, fmt.Errorf("%w: trailing data", ErrInvalidConfig)
	}
	c := Config{NodeID: node, Nodes: f.Nodes, Limits: DefaultLimits()}
	for _, a := range f.Namespaces {
		c.Namespaces = append(c.Namespaces, Assignment{Namespace: a.Namespace, Owner: a.Owner, Replicas: a.Replicas})
	}
	for _, limit := range []struct {
		from *int
		to   *int
	}{
		{f.Limits.MaxKeyBytes, &c.Limits.MaxKeyBytes}, {f.Limits.MaxValueBytes, &c.Limits.MaxValueBytes},
		{f.Limits.MaxChangeBytes, &c.Limits.MaxChangeBytes}, {f.Limits.MaxBatchOperations, &c.Limits.MaxBatchOperations},
		{f.Limits.MaxBatchBytes, &c.Limits.MaxBatchBytes},
	} {
		if limit.from != nil {
			*limit.to = *limit.from
		}
	}
	if f.Limits.BatchWait != nil {
		wait, err := time.ParseDuration(*f.Limits.BatchWait)
		if err != nil {
			return Config{}, fmt.Errorf("%w: batch_wait: %v", ErrInvalidConfig, err)
		}
		c.Limits.BatchWait = wait
	}
	if node == "" {
		return c, nil
	}
	return c, c.Validate()
}

// LoadConfig reads and parses a cluster file for the named local node.
func LoadConfig(path, node string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	return ParseConfig(data, node)
}
