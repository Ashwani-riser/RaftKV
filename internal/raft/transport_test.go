package raft

import (
	"errors"
	"testing"
	"time"
)

func TestInMemoryTransportRequestVote(t *testing.T) {
	transport := NewInMemoryTransport()

	node := NewNode("node-2", []string{"node-1", "node-3"})
	transport.RegisterNode(node)

	reply, err := transport.RequestVote(
		"node-2",
		RequestVoteArgs{
			Term:        1,
			CandidateID: "node-1",
		},
	)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !reply.VoteGranted {
		t.Fatal("expected vote to be granted")
	}

	if reply.Term != 1 {
		t.Fatalf("expected term 1, got %d", reply.Term)
	}
}

func TestInMemoryTransportUnknownNode(t *testing.T) {
	transport := NewInMemoryTransport()

	_, err := transport.RequestVote(
		"unknown-node",
		RequestVoteArgs{
			Term:        1,
			CandidateID: "node-1",
		},
	)

	if !errors.Is(err, ErrNodeNotFound) {
		t.Fatalf("expected ErrNodeNotFound, got %v", err)
	}
}

func TestInMemoryTransportDropsMessages(t *testing.T) {
	transport := NewInMemoryTransport()

	node := NewNode("node-2", []string{"node-1"})
	transport.RegisterNode(node)

	transport.DropMessages("node-2", true)

	_, err := transport.RequestVote(
		"node-2",
		RequestVoteArgs{
			Term:        1,
			CandidateID: "node-1",
		},
	)

	if !errors.Is(err, ErrMessageDropped) {
		t.Fatalf("expected ErrMessageDropped, got %v", err)
	}

	transport.DropMessages("node-2", false)

	_, err = transport.RequestVote(
		"node-2",
		RequestVoteArgs{
			Term:        1,
			CandidateID: "node-1",
		},
	)

	if err != nil {
		t.Fatalf("expected message delivery after disabling drop, got %v", err)
	}
}

func TestInMemoryTransportDelaysMessages(t *testing.T) {
	transport := NewInMemoryTransport()

	node := NewNode("node-2", []string{"node-1"})
	transport.RegisterNode(node)

	const delay = 50 * time.Millisecond
	transport.SetDelay("node-2", delay)

	start := time.Now()

	_, err := transport.RequestVote(
		"node-2",
		RequestVoteArgs{
			Term:        1,
			CandidateID: "node-1",
		},
	)

	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if elapsed < delay {
		t.Fatalf("expected at least %v delay, got %v", delay, elapsed)
	}

	transport.SetDelay("node-2", 0)
}

func TestInMemoryTransportPartitionBlocksBothDirections(t *testing.T) {
	transport := NewInMemoryTransport()

	node1 := NewNode("node-1", []string{"node-2"})
	node2 := NewNode("node-2", []string{"node-1"})

	transport.RegisterNode(node1)
	transport.RegisterNode(node2)

	transport.SetPartition("node-1", "node-2", true)

	// node-1 -> node-2
	_, err := transport.RequestVote(
		"node-2",
		RequestVoteArgs{
			Term:        1,
			CandidateID: "node-1",
		},
	)

	if !errors.Is(err, ErrNetworkPartition) {
		t.Fatalf("expected ErrNetworkPartition, got %v", err)
	}

	// node-2 -> node-1
	_, err = transport.RequestVote(
		"node-1",
		RequestVoteArgs{
			Term:        1,
			CandidateID: "node-2",
		},
	)

	if !errors.Is(err, ErrNetworkPartition) {
		t.Fatalf("expected ErrNetworkPartition in reverse direction, got %v", err)
	}
}

func TestInMemoryTransportHealsPartition(t *testing.T) {
	transport := NewInMemoryTransport()

	node1 := NewNode("node-1", []string{"node-2"})
	node2 := NewNode("node-2", []string{"node-1"})

	transport.RegisterNode(node1)
	transport.RegisterNode(node2)

	transport.SetPartition("node-1", "node-2", true)
	transport.SetPartition("node-1", "node-2", false)

	_, err := transport.RequestVote(
		"node-2",
		RequestVoteArgs{
			Term:        1,
			CandidateID: "node-1",
		},
	)

	if err != nil {
		t.Fatalf("expected communication after healing partition, got %v", err)
	}
}

func TestInMemoryTransportHealAll(t *testing.T) {
	transport := NewInMemoryTransport()

	node1 := NewNode("node-1", []string{"node-2"})
	node2 := NewNode("node-2", []string{"node-1"})

	transport.RegisterNode(node1)
	transport.RegisterNode(node2)

	transport.DropMessages("node-2", true)
	transport.SetDelay("node-2", time.Second)
	transport.SetPartition("node-1", "node-2", true)

	transport.HealAll()

	start := time.Now()

	_, err := transport.RequestVote(
		"node-2",
		RequestVoteArgs{
			Term:        1,
			CandidateID: "node-1",
		},
	)

	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("expected communication after HealAll, got %v", err)
	}

	if elapsed >= 500*time.Millisecond {
		t.Fatalf("expected delay to be cleared, but request took %v", elapsed)
	}
}
