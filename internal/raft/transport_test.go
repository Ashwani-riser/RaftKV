package raft

import (
	"errors"
	"testing"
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
