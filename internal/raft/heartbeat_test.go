package raft

import (
	"testing"
	"time"
)

func waitForCondition(t *testing.T, condition func() bool, message string) {
	t.Helper()

	deadline := time.Now().Add(time.Second)

	for time.Now().Before(deadline) {
		if condition() {
			return
		}

		time.Sleep(5 * time.Millisecond)
	}

	t.Fatal(message)
}

func TestLeaderSendsHeartbeat(t *testing.T) {
	transport := NewInMemoryTransport()

	leader := NewNode("node-1", []string{"node-2"})
	follower := NewNode("node-2", []string{"node-1"})

	transport.RegisterNode(leader)
	transport.RegisterNode(follower)

	leader.SetTransport(transport)
	follower.SetTransport(transport)

	follower.StartElectionTimer()
	defer follower.StopElectionTimer()

	follower.mu.Lock()
	initialGeneration := follower.electionTimerGeneration
	follower.mu.Unlock()

	if !leader.RunElection() {
		t.Fatal("expected node-1 to become Leader")
	}

	waitForCondition(t, func() bool {
		follower.mu.Lock()
		defer follower.mu.Unlock()

		return follower.electionTimerGeneration > initialGeneration
	}, "follower did not receive leader heartbeat")

	if leader.GetState() != Leader {
		t.Fatal("expected node-1 to remain Leader")
	}

	// Stop the heartbeat loop by stepping down the leader.
	leader.AppendEntries(AppendEntriesArgs{
		Term:     2,
		LeaderID: "node-2",
	})
}

func TestLeaderStepsDownOnHigherTermHeartbeatResponse(t *testing.T) {
	transport := NewInMemoryTransport()

	leader := NewNode("node-1", []string{"node-2"})
	follower := NewNode("node-2", []string{"node-1"})

	transport.RegisterNode(leader)
	transport.RegisterNode(follower)

	leader.SetTransport(transport)
	follower.SetTransport(transport)

	if !leader.RunElection() {
		t.Fatal("expected node-1 to become Leader")
	}

	// Advance follower to a higher term.
	follower.RequestVote(RequestVoteArgs{
		Term:        2,
		CandidateID: "node-3",
	})

	// The next heartbeat should receive term 2 and make
	// the old leader step down.
	waitForCondition(t, func() bool {
		return leader.GetState() == Follower
	}, "leader did not step down after receiving higher term")

	leader.mu.Lock()
	heartbeatStopped := leader.heartbeatStop == nil
	leader.mu.Unlock()

	if !heartbeatStopped {
		t.Fatal("expected heartbeat loop to stop after stepping down")
	}
}

func TestFollowerHandlesRepeatedHeartbeats(t *testing.T) {
	follower := NewNode("node-2", []string{"node-1"})

	follower.StartElectionTimer()
	defer follower.StopElectionTimer()

	follower.StartElection()

	follower.mu.Lock()
	initialGeneration := follower.electionTimerGeneration
	follower.mu.Unlock()

	for i := 0; i < 2; i++ {
		reply := follower.AppendEntries(AppendEntriesArgs{
			Term:     1,
			LeaderID: "node-1",
		})

		if !reply.Success {
			t.Fatal("expected heartbeat to be accepted")
		}
	}

	follower.mu.Lock()
	finalGeneration := follower.electionTimerGeneration
	follower.mu.Unlock()

	if finalGeneration < initialGeneration+2 {
		t.Fatal("expected election timer to reset for each heartbeat")
	}

	if follower.GetState() != Follower {
		t.Fatal("expected node to remain Follower")
	}
}
