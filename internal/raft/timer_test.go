package raft

import (
	"testing"
	"time"
)

func TestElectionTimerTriggersElection(t *testing.T) {
	node := NewNode("node-1", []string{"node-2"})

	node.StartElectionTimer()
	defer node.StopElectionTimer()

	time.Sleep(400 * time.Millisecond)

	if node.GetState() != Candidate {
		t.Fatal("expected node to become Candidate after timeout")
	}
}

func TestStopElectionTimerPreventsElection(t *testing.T) {
	node := NewNode("node-1", []string{"node-2"})

	node.StartElectionTimer()
	node.StopElectionTimer()

	time.Sleep(400 * time.Millisecond)

	if node.GetState() != Follower {
		t.Fatal("expected node to remain Follower after timer stop")
	}
}

func TestLeaderDoesNotStartElectionTimer(t *testing.T) {
	node := NewNode("node-1", []string{"node-2"})

	node.mu.Lock()
	node.state = Leader
	node.mu.Unlock()

	node.StartElectionTimer()
	defer node.StopElectionTimer()

	time.Sleep(400 * time.Millisecond)

	if node.GetState() != Leader {
		t.Fatal("expected node to remain Leader")
	}
}

func TestHigherTermResponseResetsElectionTimer(t *testing.T) {
	node := NewNode("node-1", []string{"node-2"})

	node.StartElectionTimer()
	defer node.StopElectionTimer()

	node.StartElection()

	node.mu.Lock()
	oldGeneration := node.electionTimerGeneration
	node.mu.Unlock()

	// Simulate receiving a response from a peer with a higher term.
	node.RecordVote(2, "node-2")

	node.mu.Lock()
	newGeneration := node.electionTimerGeneration
	currentTerm := node.currentTerm
	state := node.state
	node.mu.Unlock()

	if newGeneration <= oldGeneration {
		t.Fatal("expected election timer generation to increase")
	}

	if currentTerm != 2 {
		t.Fatalf("expected term 2, got %d", currentTerm)
	}

	if state != Follower {
		t.Fatal("expected node to step down to Follower")
	}
}
