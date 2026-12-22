package raft

import (
	"testing"
	"time"
)

func TestNodeStartEnablesElectionTimer(t *testing.T) {
	node := NewNode("node-1", []string{"node-2"})

	node.Start()
	defer node.Stop()

	node.mu.Lock()
	enabled := node.electionTimerEnabled
	timer := node.electionTimer
	node.mu.Unlock()

	if !enabled {
		t.Fatal("expected election timer to be enabled after Start")
	}

	if timer == nil {
		t.Fatal("expected election timer to be initialized")
	}
}

func TestNodeStopDisablesElectionTimer(t *testing.T) {
	node := NewNode("node-1", []string{"node-2"})

	node.Start()
	node.Stop()

	node.mu.Lock()
	enabled := node.electionTimerEnabled
	timer := node.electionTimer
	stopped := node.stopped
	node.mu.Unlock()

	if !stopped {
		t.Fatal("expected node to be stopped")
	}

	if enabled {
		t.Fatal("expected election timer to be disabled")
	}

	if timer != nil {
		t.Fatal("expected election timer to be nil")
	}
}

func TestStoppedNodeCannotRunElection(t *testing.T) {
	node := NewNode("node-1", []string{"node-2"})

	node.Start()
	node.Stop()

	if node.RunElection() {
		t.Fatal("stopped node should not win an election")
	}

	if node.GetState() != Follower {
		t.Fatal("stopped node should remain Follower")
	}
}

func TestLeaderStepDownRestartsElectionTimer(t *testing.T) {
	transport := NewInMemoryTransport()

	leader := NewNode("node-1", []string{"node-2"})
	follower := NewNode("node-2", []string{"node-1"})

	transport.RegisterNode(leader)
	transport.RegisterNode(follower)

	leader.SetTransport(transport)
	follower.SetTransport(transport)

	leader.Start()
	follower.Start()

	defer leader.Stop()
	defer follower.Stop()

	if !leader.RunElection() {
		t.Fatal("expected node-1 to become Leader")
	}

	leader.mu.Lock()
	leaderTimerEnabled := leader.electionTimerEnabled
	leader.mu.Unlock()

	if leaderTimerEnabled {
		t.Fatal("leader election timer should be disabled")
	}

	// Higher-term heartbeat makes the leader step down.
	reply := leader.AppendEntries(AppendEntriesArgs{
		Term:     2,
		LeaderID: "node-2",
	})

	if !reply.Success {
		t.Fatal("expected higher-term heartbeat to be accepted")
	}

	leader.mu.Lock()
	timerEnabled := leader.electionTimerEnabled
	timer := leader.electionTimer
	leader.mu.Unlock()

	if leader.GetState() != Follower {
		t.Fatal("expected leader to become Follower")
	}

	if !timerEnabled {
		t.Fatal("expected election timer to restart after step-down")
	}

	if timer == nil {
		t.Fatal("expected election timer to be initialized after step-down")
	}

	// Allow a short moment for any asynchronous timer activity.
	time.Sleep(10 * time.Millisecond)
}
