package raft

import (
	"bytes"
	"testing"
)

func TestThreeNodePartitionAndRecovery(t *testing.T) {
	transport := NewInMemoryTransport()

	node1 := NewNode("node-1", []string{"node-2", "node-3"})
	node2 := NewNode("node-2", []string{"node-1", "node-3"})
	node3 := NewNode("node-3", []string{"node-1", "node-2"})

	nodes := []*Node{node1, node2, node3}

	for _, node := range nodes {
		transport.RegisterNode(node)
		node.transport = transport
	}

	// Phase 1: Node 1 becomes the initial leader.
	if !node1.RunElection() {
		t.Fatal("node-1 failed to become initial leader")
	}

	if node1.GetState() != Leader {
		t.Fatal("expected node-1 to be leader")
	}

	// Phase 2: Isolate node-1 from the other two nodes.
	transport.SetPartition("node-1", "node-2", true)
	transport.SetPartition("node-1", "node-3", true)

	// Node 2 starts a new election.
	// Node 3 can vote, but node 1 is unreachable.
	if !node2.RunElection() {
		t.Fatal("node-2 failed to become leader with majority")
	}

	if node2.GetState() != Leader {
		t.Fatal("expected node-2 to become leader")
	}

	if node1.GetState() != Leader {
		t.Fatal("expected isolated node-1 to remain unaware of the new leader")
	}

	// Phase 3: Add an entry to the new leader's log.
	command := []byte(`{"type":"PUT","key":"name","value":"Ashwani"}`)

	node2.mu.Lock()
	node2.log = append(node2.log, LogEntry{
		Index:   1,
		Term:    node2.currentTerm,
		Command: command,
	})
	node2.mu.Unlock()

	// Restore network communication.
	transport.HealAll()

	// Replicate the new leader's log to the old leader.
	node2.mu.Lock()
	currentTerm := node2.currentTerm
	node2.mu.Unlock()

	stopCh := make(chan struct{})
	node2.replicateToPeer(currentTerm, "node-1", stopCh)

	// Phase 4: Verify old leader steps down.
	if node1.GetState() != Follower {
		t.Fatal("expected old leader node-1 to step down")
	}

	// Verify both nodes have matching logs.
	node1.mu.Lock()
	node1Log := append([]LogEntry(nil), node1.log...)
	node1.mu.Unlock()

	node2.mu.Lock()
	node2Log := append([]LogEntry(nil), node2.log...)
	node2.mu.Unlock()

	if len(node1Log) != len(node2Log) {
		t.Fatalf(
			"log length mismatch: node-1=%d, node-2=%d",
			len(node1Log),
			len(node2Log),
		)
	}

	for i := range node1Log {
		if node1Log[i].Index != node2Log[i].Index ||
			node1Log[i].Term != node2Log[i].Term ||
			!bytes.Equal(node1Log[i].Command, node2Log[i].Command) {
			t.Fatalf("log mismatch at index %d", i)
		}
	}

	if node1Log[0].Index != 1 {
		t.Fatal("expected replicated log entry at index 1")
	}
}
