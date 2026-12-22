package raft

import (
	"fmt"
	"reflect"
	"testing"
)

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

func TestAppendEntriesReplicatesLogEntries(t *testing.T) {
	node := NewNode("node-1", []string{"node-2"})

	entries := []LogEntry{
		{Index: 1, Term: 1, Command: []byte("PUT name Ashwani")},
		{Index: 2, Term: 1, Command: []byte("PUT language Go")},
	}

	reply := node.AppendEntries(AppendEntriesArgs{
		Term:     1,
		LeaderID: "node-2",
		Entries:  entries,
	})

	if !reply.Success {
		t.Fatal("expected log entries to be accepted")
	}

	node.mu.Lock()
	defer node.mu.Unlock()

	if !reflect.DeepEqual(node.log, entries) {
		t.Fatalf("expected log %+v, got %+v", entries, node.log)
	}
}

func TestAppendEntriesRejectsPreviousLogMismatch(t *testing.T) {
	node := NewNode("node-1", []string{"node-2"})

	node.mu.Lock()
	node.log = []LogEntry{
		{Index: 1, Term: 1, Command: []byte("PUT A")},
	}
	node.mu.Unlock()

	reply := node.AppendEntries(AppendEntriesArgs{
		Term:         2,
		LeaderID:     "node-2",
		PrevLogIndex: 1,
		PrevLogTerm:  2,
		Entries: []LogEntry{
			{Index: 2, Term: 2, Command: []byte("PUT B")},
		},
	})

	if reply.Success {
		t.Fatal("expected previous log mismatch to be rejected")
	}
}

func TestAppendEntriesReplacesConflictingSuffix(t *testing.T) {
	node := NewNode("node-1", []string{"node-2"})

	node.mu.Lock()
	node.log = []LogEntry{
		{Index: 1, Term: 1, Command: []byte("PUT A")},
		{Index: 2, Term: 1, Command: []byte("PUT OLD")},
		{Index: 3, Term: 1, Command: []byte("PUT OLD2")},
	}
	node.mu.Unlock()

	newEntries := []LogEntry{
		{Index: 2, Term: 2, Command: []byte("PUT B")},
		{Index: 3, Term: 2, Command: []byte("PUT C")},
	}

	reply := node.AppendEntries(AppendEntriesArgs{
		Term:         2,
		LeaderID:     "node-2",
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		Entries:      newEntries,
	})

	if !reply.Success {
		t.Fatal("expected conflicting suffix to be replaced")
	}

	expected := []LogEntry{
		{Index: 1, Term: 1, Command: []byte("PUT A")},
		{Index: 2, Term: 2, Command: []byte("PUT B")},
		{Index: 3, Term: 2, Command: []byte("PUT C")},
	}

	node.mu.Lock()
	defer node.mu.Unlock()

	if !reflect.DeepEqual(node.log, expected) {
		t.Fatalf("expected log %+v, got %+v", expected, node.log)
	}
}

func TestAppendEntriesDoesNotDuplicateExistingEntries(t *testing.T) {
	node := NewNode("node-1", []string{"node-2"})

	entries := []LogEntry{
		{Index: 1, Term: 1, Command: []byte("PUT A")},
		{Index: 2, Term: 1, Command: []byte("PUT B")},
	}

	node.mu.Lock()
	node.log = append(node.log, entries...)
	node.mu.Unlock()

	reply := node.AppendEntries(AppendEntriesArgs{
		Term:     1,
		LeaderID: "node-2",
		Entries:  entries,
	})

	if !reply.Success {
		t.Fatal("expected duplicate entries to be accepted")
	}

	node.mu.Lock()
	defer node.mu.Unlock()

	if !reflect.DeepEqual(node.log, entries) {
		t.Fatalf("expected no duplicate entries, got %+v", node.log)
	}
}

type retryStateMachine struct {
	attempts int
}

func (sm *retryStateMachine) Put(key, value string) error {
	sm.attempts++

	if sm.attempts == 1 {
		return fmt.Errorf("temporary apply failure")
	}

	return nil
}

func (sm *retryStateMachine) Delete(key string) error {
	return nil
}

func TestAppendEntriesRetriesFailedCommittedApply(t *testing.T) {
	node := NewNode("follower", []string{"leader"})

	sm := &retryStateMachine{}
	if err := node.SetStateMachine(sm); err != nil {
		t.Fatalf("SetStateMachine failed: %v", err)
	}

	command, err := EncodeCommand(Command{
		Type:  "PUT",
		Key:   "name",
		Value: "Ashwani",
	})
	if err != nil {
		t.Fatalf("EncodeCommand failed: %v", err)
	}

	args := AppendEntriesArgs{
		Term:         1,
		LeaderID:     "leader",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries: []LogEntry{
			{
				Index:   1,
				Term:    1,
				Command: command,
			},
		},
		LeaderCommit: 1,
	}

	firstReply := node.AppendEntries(args)

	if !firstReply.Success {
		t.Fatal("expected successful replication despite apply failure")
	}

	if node.commitIndex != 1 {
		t.Fatalf("expected commitIndex 1, got %d", node.commitIndex)
	}

	if node.lastApplied != 0 {
		t.Fatalf("expected lastApplied 0 after failure, got %d", node.lastApplied)
	}

	// Simulate the next heartbeat with the same LeaderCommit.
	secondReply := node.AppendEntries(args)

	if !secondReply.Success {
		t.Fatal("expected second AppendEntries to succeed")
	}

	if sm.attempts != 2 {
		t.Fatalf("expected 2 apply attempts, got %d", sm.attempts)
	}

	if node.lastApplied != 1 {
		t.Fatalf("expected lastApplied 1, got %d", node.lastApplied)
	}

	if node.lastApplyErr != nil {
		t.Fatalf("expected no apply error, got %v", node.lastApplyErr)
	}
}
