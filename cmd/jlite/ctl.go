package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"time"

	"jlite"
)

const ctlUsage = "usage: jlite ctl [--socket path] [--namespace name] namespaces|metrics|drain|status|placement|nominate-standby node revision|withdraw-standby node revision|fence-owner revision|revoke-owner revision|switchover node revision|promote revision|add-standby node revision|remove-standby node revision|change-policy file revision|create-namespace file|delete-namespace revision|retry-open|get key [min-sequence]|wait-received token|wait-applied token|put request-id key value|delete request-id key|provision-transactions|transact file|transaction id|await-transaction id|provision-changes|changes subscription [table]|unsubscribe subscription [table]|write file|read file|read-snapshot file|search limit file|schema|change-schema file|add-stores file|remove-stores file"

// parseCtl completes c, which holds the ctl flags, from the operation and
// its arguments.
func parseCtl(a []string, c *command) error {
	if len(a) == 0 {
		return errors.New(ctlUsage)
	}
	op, n := a[0], len(a)
	c.Operation = op
	if err := checkCtlFlags(op, *c); err != nil {
		return err
	}
	var err error
	switch {
	case (op == "namespaces" || op == "metrics" || op == "drain" || op == "provision-transactions" || op == "provision-changes") && n == 1:
	case (op == "status" || op == "placement" || op == "retry-open" || op == "schema") && n == 1:
	case (op == "changes" || op == "unsubscribe") && (n == 2 || n == 3):
		c.Subscription = a[1]
		if n == 3 {
			c.Table = a[2]
		}
	case op == "transact" && n == 2:
		var t jlite.TransactionRequest
		t, err = readTransaction(a[1])
		c.Transaction = &t
	case (op == "transaction" || op == "await-transaction") && n == 2:
		c.TransactionID = a[1]
	case op == "write" && n == 2:
		c.Write = new(jlite.WriteRequest)
		err = readJSON(a[1], "write", c.Write)
	case op == "read" && n == 2:
		c.Read = new(jlite.ReadRequest)
		err = readJSON(a[1], "read", c.Read)
	case op == "read-snapshot" && n == 2:
		err = readJSON(a[1], "snapshot", &c.Snapshot)
	case op == "search" && n == 3:
		if c.Limit, err = strconv.Atoi(a[1]); err != nil || c.Limit <= 0 {
			return errors.New("invalid search limit")
		}
		err = readJSON(a[2], "search", &c.Searches)
	case op == "change-schema" && n == 2:
		err = readJSON(a[1], "schema", &c.Tables)
	case (op == "add-stores" || op == "remove-stores") && n == 2:
		err = readJSON(a[1], "stores", &c.Stores)
	case (op == "fence-owner" || op == "revoke-owner" || op == "promote" || op == "delete-namespace") && n == 2:
		c.Revision, err = parseRevision(a[1])
	case (op == "nominate-standby" || op == "withdraw-standby" || op == "add-standby" || op == "remove-standby" || op == "switchover") && n == 3:
		c.Standby = a[1]
		c.Revision, err = parseRevision(a[2])
	case op == "change-policy" && n == 3:
		c.Policy = new(jlite.NamespacePolicy)
		if err = readJSON(a[1], "policy", c.Policy); err == nil {
			c.Revision, err = parseRevision(a[2])
		}
	case op == "create-namespace" && n == 2:
		c.Assignment = new(jlite.Assignment)
		err = readJSON(a[1], "namespace", c.Assignment)
	case (op == "wait-received" || op == "wait-applied") && n == 2:
		c.CommitToken = a[1]
	case op == "get" && (n == 2 || n == 3):
		c.Key = a[1]
		if n == 3 {
			if c.MinSequence, err = strconv.ParseUint(a[2], 10, 64); err != nil {
				return errors.New("invalid minimum sequence")
			}
		}
	case op == "put" && n == 4:
		c.RequestID, c.Key, c.Value = a[1], a[2], a[3]
	case op == "delete" && n == 3:
		c.RequestID, c.Key = a[1], a[2]
	default:
		return errors.New("invalid control arguments")
	}
	return err
}

func parseRevision(s string) (uint64, error) {
	rev, err := strconv.ParseUint(s, 10, 64)
	if err != nil || rev == 0 {
		return 0, errors.New("invalid assignment revision")
	}
	return rev, nil
}

// checkCtlFlags rejects a ctl flag that op does not take.
func checkCtlFlags(op string, c command) error {
	switch {
	case c.OwnershipEpoch != 0 && op != "get" && op != "put" && op != "delete":
		return errors.New("--ownership-epoch requires get, put or delete")
	case c.CommitToken != "" && op != "get":
		return errors.New("--token requires get")
	case c.RequestEpoch != 0 && op != "put" && op != "delete":
		return errors.New("--request-epoch requires put or delete")
	}
	return nil
}

// ctl sends c to the node's socket and prints the reply; a reply error
// fails the command.
func ctl(socket string, c command) error {
	r, err := requestSocket(socket, c)
	if err != nil {
		return err
	}
	if err := json.NewEncoder(os.Stdout).Encode(r); err != nil {
		return err
	}
	if r.Error != "" {
		return errors.New(r.Error)
	}
	return nil
}

func requestSocket(path string, c command) (response, error) {
	conn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return response{}, err
	}
	defer conn.Close()
	timeout := 6 * time.Second
	if c.longWait() {
		timeout = 66 * time.Second
	}
	_ = conn.SetDeadline(time.Now().Add(timeout))
	if err := json.NewEncoder(conn).Encode(c); err != nil {
		return response{}, err
	}
	if err := conn.CloseWrite(); err != nil {
		return response{}, err
	}
	var r response
	err = json.NewDecoder(io.LimitReader(conn, 2<<20)).Decode(&r)
	return r, err
}

// readTransaction reads a TransactionRequest from a file, or "-" for stdin.
// A missing ID is generated; the result reports it for retries.
func readTransaction(path string) (jlite.TransactionRequest, error) {
	var t jlite.TransactionRequest
	if err := readJSON(path, "transaction", &t); err != nil {
		return t, err
	}
	if t.ID == "" {
		t.ID = jlite.NewTransactionID()
	}
	return t, nil
}

// readJSON decodes one JSON value of the named kind from a file, or "-" for
// stdin.
func readJSON(path, kind string, v any) error {
	in := os.Stdin
	if path != "-" {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		in = f
	}
	decoder := json.NewDecoder(io.LimitReader(in, 2<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(v); err != nil {
		return fmt.Errorf("invalid %s JSON: %w", kind, err)
	}
	return nil
}
