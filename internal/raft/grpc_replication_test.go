package raft

import (
	"bytes"
	"encoding/json"
	"sync"
	"testing"
	"time"
)

type grpcTestStateMachine struct {
	mu     sync.Mutex
	values map[string]string
}

func newGRPCTestStateMachine() *grpcTestStateMachine {
	return &grpcTestStateMachine{
		values: make(map[string]string),
	}
}

func (s *grpcTestStateMachine) Put(key, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.values[key] = value
	return nil
}

func (s *grpcTestStateMachine) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.values, key)
	return nil
}

func (s *grpcTestStateMachine) Get(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	value, ok := s.values[key]
	return value, ok
}

func TestThreeNodeGRPCLogReplication(t *testing.T) {
	node1 := NewNode("node-1", []string{"node-2", "node-3"})
	node2 := NewNode("node-2", []string{"node-1", "node-3"})
	node3 := NewNode("node-3", []string{"node-1", "node-2"})

	nodes := map[string]*Node{
		"node-1": node1,
		"node-2": node2,
		"node-3": node3,
	}

	// Attach independent state machines.
	stateMachines := map[string]*grpcTestStateMachine{
		"node-1": newGRPCTestStateMachine(),
		"node-2": newGRPCTestStateMachine(),
		"node-3": newGRPCTestStateMachine(),
	}

	for id, node := range nodes {
		if err := node.SetStateMachine(stateMachines[id]); err != nil {
			t.Fatalf("failed to attach state machine to %s: %v", id, err)
		}
	}

	// Start gRPC servers.
	servers := make(map[string]*GRPCServerHandle)

	for id, node := range nodes {
		server, err := StartGRPCServer(node, "127.0.0.1:0")
		if err != nil {
			t.Fatalf("failed to start server for %s: %v", id, err)
		}

		servers[id] = server
	}

	transports := make(map[string]*GRPCTransport)

	defer func() {
		for _, node := range nodes {
			node.Stop()
		}

		for _, transport := range transports {
			_ = transport.Close()
		}

		for _, server := range servers {
			_ = server.Close()
		}
	}()

	// Configure gRPC transport for every node.
	for id, node := range nodes {
		addresses := make(map[string]string)

		for peerID, server := range servers {
			if peerID != id {
				addresses[peerID] = server.Addr().String()
			}
		}

		transport, err := NewGRPCTransport(addresses)
		if err != nil {
			t.Fatalf("transport creation failed for %s: %v", id, err)
		}

		if err := transport.SetTimeout(2 * time.Second); err != nil {
			t.Fatalf("failed to set timeout for %s: %v", id, err)
		}

		transports[id] = transport
		node.SetTransport(transport)
	}

	// Start all nodes.
	for _, node := range nodes {
		node.Start()
	}

	// Elect node-1 as leader.
	if !node1.RunElection() {
		t.Fatal("node-1 failed to become leader")
	}

	// Encode a valid Raft command.
	command, err := json.Marshal(Command{
		Type:  "PUT",
		Key:   "name",
		Value: "Ashwani",
	})
	if err != nil {
		t.Fatalf("failed to encode command: %v", err)
	}

	// Propose command on leader.
	index, term, err := node1.ProposeWithTerm(command)
	if err != nil {
		t.Fatalf("proposal failed: %v", err)
	}

	if index != 1 {
		t.Fatalf("expected index 1, got %d", index)
	}

	if term == 0 {
		t.Fatal("expected non-zero term")
	}

	// Wait for heartbeat-based replication and application.
	deadline := time.Now().Add(5 * time.Second)

	for time.Now().Before(deadline) {
		allApplied := true

		for _, node := range nodes {
			if node.LastAppliedIndex() < index {
				allApplied = false
				break
			}
		}

		if allApplied {
			break
		}

		time.Sleep(20 * time.Millisecond)
	}

	// Verify applied index on every node.
	for id, node := range nodes {
		if applied := node.LastAppliedIndex(); applied < index {
			t.Fatalf(
				"%s did not apply entry %d; last applied: %d",
				id,
				index,
				applied,
			)
		}
	}

	// Verify replicated log entries.
	for id, node := range nodes {
		node.mu.Lock()

		if len(node.log) < 1 {
			node.mu.Unlock()
			t.Fatalf("%s has an empty log", id)
		}

		entry := node.log[0]
		node.mu.Unlock()

		if entry.Index != index ||
			entry.Term != term ||
			!bytes.Equal(entry.Command, command) {
			t.Fatalf("%s has a different replicated entry: %+v", id, entry)
		}
	}

	// Verify application state on all three nodes.
	for id, stateMachine := range stateMachines {
		value, ok := stateMachine.Get("name")

		if !ok {
			t.Fatalf("%s state machine does not contain key 'name'", id)
		}

		if value != "Ashwani" {
			t.Fatalf("%s has incorrect value: got %q", id, value)
		}
	}
}
