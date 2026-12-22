package raft

import "testing"

func TestAppendEntriesRejectsOlderTerm(t *testing.T) {
	node := NewNode("node-1", []string{"node-2"})

	node.mu.Lock()
	node.currentTerm = 3
	node.mu.Unlock()

	reply := node.AppendEntries(AppendEntriesArgs{
		Term:     2,
		LeaderID: "node-2",
	})

	if reply.Success {
		t.Fatal("expected older-term heartbeat to be rejected")
	}

	if reply.Term != 3 {
		t.Fatalf("expected term 3, got %d", reply.Term)
	}
}

func TestAppendEntriesAcceptsValidHeartbeat(t *testing.T) {
	node := NewNode("node-1", []string{"node-2"})

	reply := node.AppendEntries(AppendEntriesArgs{
		Term:     1,
		LeaderID: "node-2",
	})

	if !reply.Success {
		t.Fatal("expected valid heartbeat to be accepted")
	}

	if reply.Term != 1 {
		t.Fatalf("expected term 1, got %d", reply.Term)
	}

	if node.GetState() != Follower {
		t.Fatal("expected node to remain Follower")
	}
}

func TestAppendEntriesCandidateBecomesFollower(t *testing.T) {
	node := NewNode("node-1", []string{"node-2"})

	node.StartElection()

	if node.GetState() != Candidate {
		t.Fatal("expected node to become Candidate")
	}

	reply := node.AppendEntries(AppendEntriesArgs{
		Term:     1,
		LeaderID: "node-2",
	})

	if !reply.Success {
		t.Fatal("expected heartbeat to be accepted")
	}

	if node.GetState() != Follower {
		t.Fatal("expected Candidate to become Follower")
	}
}

func TestAppendEntriesHigherTermUpdatesTermAndResetsTimer(t *testing.T) {
	node := NewNode("node-1", []string{"node-2"})

	node.StartElectionTimer()
	defer node.StopElectionTimer()

	node.StartElection()

	node.mu.Lock()
	oldGeneration := node.electionTimerGeneration
	node.mu.Unlock()

	reply := node.AppendEntries(AppendEntriesArgs{
		Term:     2,
		LeaderID: "node-2",
	})

	node.mu.Lock()
	newGeneration := node.electionTimerGeneration
	currentTerm := node.currentTerm
	node.mu.Unlock()

	if !reply.Success {
		t.Fatal("expected higher-term heartbeat to be accepted")
	}

	if currentTerm != 2 {
		t.Fatalf("expected current term 2, got %d", currentTerm)
	}

	if newGeneration <= oldGeneration {
		t.Fatal("expected election timer to reset")
	}

	if node.GetState() != Follower {
		t.Fatal("expected node to become Follower")
	}
}
