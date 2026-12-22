package raft

import (
	"sync"
	"testing"
)

func TestThreeNodeLeaderElection(t *testing.T) {
	transport := NewInMemoryTransport()

	node1 := NewNode("node-1", []string{"node-2", "node-3"})
	node2 := NewNode("node-2", []string{"node-1", "node-3"})
	node3 := NewNode("node-3", []string{"node-1", "node-2"})

	nodes := []*Node{node1, node2, node3}

	for _, node := range nodes {
		transport.RegisterNode(node)
		node.SetTransport(transport)
	}

	if !node1.RunElection() {
		t.Fatal("node-1 failed to become leader")
	}

	if node1.GetState() != Leader {
		t.Fatal("node-1 is not in Leader state")
	}
}

func TestFiveNodeLeaderElection(t *testing.T) {
	transport := NewInMemoryTransport()

	node1 := NewNode("node-1", []string{
		"node-2", "node-3", "node-4", "node-5",
	})
	node2 := NewNode("node-2", []string{
		"node-1", "node-3", "node-4", "node-5",
	})
	node3 := NewNode("node-3", []string{
		"node-1", "node-2", "node-4", "node-5",
	})
	node4 := NewNode("node-4", []string{
		"node-1", "node-2", "node-3", "node-5",
	})
	node5 := NewNode("node-5", []string{
		"node-1", "node-2", "node-3", "node-4",
	})

	nodes := []*Node{node1, node2, node3, node4, node5}

	for _, node := range nodes {
		transport.RegisterNode(node)
		node.SetTransport(transport)
	}

	if !node1.RunElection() {
		t.Fatal("node-1 failed to become leader")
	}

	if node1.GetState() != Leader {
		t.Fatal("node-1 is not in Leader state")
	}
}

func TestElectionFailsWithoutMajority(t *testing.T) {
	transport := NewInMemoryTransport()

	node1 := NewNode("node-1", []string{
		"node-2", "node-3", "node-4", "node-5",
	})
	node2 := NewNode("node-2", []string{
		"node-1", "node-3", "node-4", "node-5",
	})

	transport.RegisterNode(node1)
	transport.RegisterNode(node2)

	node1.SetTransport(transport)

	if node1.RunElection() {
		t.Fatal("node-1 should not become leader without majority")
	}

	if node1.GetState() != Candidate {
		t.Fatal("node-1 should remain Candidate without majority")
	}
}

func TestElectionStepsDownOnHigherTerm(t *testing.T) {
	transport := NewInMemoryTransport()

	node1 := NewNode("node-1", []string{"node-2", "node-3"})
	node2 := NewNode("node-2", []string{"node-1", "node-3"})

	node2.RequestVote(RequestVoteArgs{
		Term:        2,
		CandidateID: "another-node",
	})

	transport.RegisterNode(node2)
	node1.SetTransport(transport)

	if node1.RunElection() {
		t.Fatal("node-1 should not become leader after receiving higher term")
	}

	if node1.GetState() != Follower {
		t.Fatal("node-1 should step down to Follower")
	}
}

func TestConcurrentRunElection(t *testing.T) {
	const goroutines = 10

	node := NewNode("node-1", []string{"node-2"})

	var wg sync.WaitGroup

	for i := 0; i < goroutines; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()
			node.RunElection()
		}()
	}

	wg.Wait()

	node.mu.Lock()
	finalTerm := node.currentTerm
	node.mu.Unlock()

	if finalTerm != goroutines {
		t.Fatalf(
			"expected term %d after %d elections, got %d",
			goroutines,
			goroutines,
			finalTerm,
		)
	}
}

// Candidate with an older last log term should be rejected.
func TestRequestVoteRejectsOlderLogTerm(t *testing.T) {
	node := NewNode("node-1", []string{"node-2"})

	node.mu.Lock()
	node.currentTerm = 2
	node.log = []LogEntry{
		{Index: 1, Term: 2, Command: []byte("PUT A")},
	}
	node.mu.Unlock()

	reply := node.RequestVote(RequestVoteArgs{
		Term:         2,
		CandidateID:  "node-2",
		LastLogIndex: 10,
		LastLogTerm:  1,
	})

	if reply.VoteGranted {
		t.Fatal("expected vote to be rejected for older log term")
	}
}

// Candidate with a newer last log term should be accepted.
func TestRequestVoteAcceptsNewerLogTerm(t *testing.T) {
	node := NewNode("node-1", []string{"node-2"})

	node.mu.Lock()
	node.currentTerm = 2
	node.log = []LogEntry{
		{Index: 1, Term: 1, Command: []byte("PUT A")},
	}
	node.mu.Unlock()

	reply := node.RequestVote(RequestVoteArgs{
		Term:         2,
		CandidateID:  "node-2",
		LastLogIndex: 1,
		LastLogTerm:  2,
	})

	if !reply.VoteGranted {
		t.Fatal("expected vote to be granted for newer log term")
	}
}

// If terms are equal, candidate with greater index should be accepted.
func TestRequestVoteAcceptsGreaterLogIndex(t *testing.T) {
	node := NewNode("node-1", []string{"node-2"})

	node.mu.Lock()
	node.currentTerm = 2
	node.log = []LogEntry{
		{Index: 1, Term: 2, Command: []byte("PUT A")},
		{Index: 2, Term: 2, Command: []byte("PUT B")},
	}
	node.mu.Unlock()

	reply := node.RequestVote(RequestVoteArgs{
		Term:         2,
		CandidateID:  "node-2",
		LastLogIndex: 3,
		LastLogTerm:  2,
	})

	if !reply.VoteGranted {
		t.Fatal("expected vote to be granted for greater log index")
	}
}

// If terms are equal, candidate with smaller index should be rejected.
func TestRequestVoteRejectsSmallerLogIndex(t *testing.T) {
	node := NewNode("node-1", []string{"node-2"})

	node.mu.Lock()
	node.currentTerm = 2
	node.log = []LogEntry{
		{Index: 1, Term: 2, Command: []byte("PUT A")},
		{Index: 2, Term: 2, Command: []byte("PUT B")},
	}
	node.mu.Unlock()

	reply := node.RequestVote(RequestVoteArgs{
		Term:         2,
		CandidateID:  "node-2",
		LastLogIndex: 1,
		LastLogTerm:  2,
	})

	if reply.VoteGranted {
		t.Fatal("expected vote to be rejected for smaller log index")
	}
}
