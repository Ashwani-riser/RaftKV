package raft

import (
	"testing"
	"time"
)

func TestGRPCTransportRequestVoteAndAppendEntries(t *testing.T) {
	follower := NewNode("node-2", []string{"node-1"})

	server, err := StartGRPCServer(follower, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to start gRPC server: %v", err)
	}
	defer server.Close()

	transport, err := NewGRPCTransport(map[string]string{
		"node-2": server.Addr().String(),
	})
	if err != nil {
		t.Fatalf("failed to create gRPC transport: %v", err)
	}
	defer transport.Close()

	if err := transport.SetTimeout(2 * time.Second); err != nil {
		t.Fatalf("failed to set transport timeout: %v", err)
	}

	// Test RequestVote RPC.
	voteReply, err := transport.RequestVote("node-2", RequestVoteArgs{
		Term:         1,
		CandidateID:  "node-1",
		LastLogIndex: 0,
		LastLogTerm:  0,
	})
	if err != nil {
		t.Fatalf("RequestVote RPC failed: %v", err)
	}

	if !voteReply.VoteGranted {
		t.Fatal("expected follower to grant vote")
	}

	if voteReply.Term != 1 {
		t.Fatalf("expected term 1, got %d", voteReply.Term)
	}

	// Test AppendEntries RPC.
	appendReply, err := transport.AppendEntries("node-2", AppendEntriesArgs{
		Term:         1,
		LeaderID:     "node-1",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries:      nil,
		LeaderCommit: 0,
	})
	if err != nil {
		t.Fatalf("AppendEntries RPC failed: %v", err)
	}

	if !appendReply.Success {
		t.Fatal("expected AppendEntries to succeed")
	}

	if appendReply.Term != 1 {
		t.Fatalf("expected term 1, got %d", appendReply.Term)
	}
}
