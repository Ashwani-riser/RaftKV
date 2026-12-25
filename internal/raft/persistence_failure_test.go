package raft

import (
	"errors"
	"path/filepath"
	"testing"
)

var errDiskFailure = errors.New("simulated disk failure")

type failingPersister struct {
	state    PersistentState
	failSave bool
}

func (p *failingPersister) Save(state PersistentState) error {
	if p.failSave {
		return errDiskFailure
	}

	p.state = state
	return nil
}

func (p *failingPersister) Load() (PersistentState, error) {
	return p.state, nil
}

func TestRunElectionStopsOnPersistenceFailure(t *testing.T) {
	node := NewNode("node1", []string{"node2"})
	node.persister = &failingPersister{failSave: true}

	if node.RunElection() {
		t.Fatal("election should not succeed when persistence fails")
	}

	if node.GetState() != Follower {
		t.Fatal("node should return to follower state")
	}

	if !errors.Is(node.PersistenceError(), errDiskFailure) {
		t.Fatal("expected persistence error")
	}
}

func TestRequestVoteRejectsVoteOnPersistenceFailure(t *testing.T) {
	node := NewNode("node1", []string{"node2"})
	node.persister = &failingPersister{failSave: true}

	reply := node.RequestVote(RequestVoteArgs{
		Term:        1,
		CandidateID: "node2",
	})

	if reply.VoteGranted {
		t.Fatal("vote must not be granted when persistence fails")
	}
}

func TestAppendEntriesRejectsOnPersistenceFailure(t *testing.T) {
	node := NewNode("node1", []string{"node2"})
	node.persister = &failingPersister{failSave: true}

	reply := node.AppendEntries(AppendEntriesArgs{
		Term:     1,
		LeaderID: "node2",
		Entries: []LogEntry{
			{
				Index:   1,
				Term:    1,
				Command: []byte(`{"type":"PUT","key":"name","value":"Ashwani"}`),
			},
		},
	})

	if reply.Success {
		t.Fatal("AppendEntries must fail when persistence fails")
	}

	if len(node.log) != 0 {
		t.Fatal("log should be rolled back after persistence failure")
	}
}

func TestFilePersisterStillWorksAfterFailureTests(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.json")

	persister, err := NewFilePersister(path)
	if err != nil {
		t.Fatal(err)
	}

	state := PersistentState{CurrentTerm: 1}

	if err := persister.Save(state); err != nil {
		t.Fatalf("Save failed: %v", err)
	}
}

func TestRunElectionRestoresStateOnPersistenceFailure(t *testing.T) {
	node := NewNode("node1", []string{"node2"})

	// Set an existing state before starting the election.
	node.currentTerm = 4
	node.votedFor = "node2"
	node.state = Candidate
	node.votesReceived = map[string]bool{
		"node1": true,
		"node2": true,
	}

	node.persister = &failingPersister{
		failSave: true,
	}

	if node.RunElection() {
		t.Fatal("expected election to fail")
	}

	if node.currentTerm != 4 {
		t.Fatalf("expected term 4 after rollback, got %d", node.currentTerm)
	}

	if node.votedFor != "node2" {
		t.Fatalf("expected previous vote node2, got %q", node.votedFor)
	}

	if node.state != Candidate {
		t.Fatalf("expected previous state Candidate, got %v", node.state)
	}

	if len(node.votesReceived) != 2 ||
		!node.votesReceived["node1"] ||
		!node.votesReceived["node2"] {
		t.Fatal("votesReceived was not restored correctly")
	}
}

func TestStartElectionRestoresStateOnPersistenceFailure(t *testing.T) {
	node := NewNode("node1", []string{"node2"})

	node.currentTerm = 5
	node.votedFor = "node2"
	node.state = Follower
	node.votesReceived = map[string]bool{
		"node2": true,
	}

	node.persister = &failingPersister{
		failSave: true,
	}

	term := node.StartElection()

	if term != 5 {
		t.Fatalf("expected term 5 after rollback, got %d", term)
	}

	if node.currentTerm != 5 {
		t.Fatalf("expected currentTerm 5, got %d", node.currentTerm)
	}

	if node.votedFor != "node2" {
		t.Fatalf("expected previous vote node2, got %q", node.votedFor)
	}

	if node.state != Follower {
		t.Fatalf("expected Follower after rollback, got %v", node.state)
	}

	if len(node.votesReceived) != 1 || !node.votesReceived["node2"] {
		t.Fatal("votesReceived was not restored correctly")
	}
}

func TestAppendEntriesRestoresTermAndVoteOnPersistenceFailure(t *testing.T) {
	node := NewNode("node1", []string{"node2"})

	node.currentTerm = 3
	node.votedFor = "node1"

	node.persister = &failingPersister{
		failSave: true,
	}

	reply := node.AppendEntries(AppendEntriesArgs{
		Term:     4,
		LeaderID: "node2",
	})

	if reply.Success {
		t.Fatal("expected AppendEntries to fail")
	}

	if node.currentTerm != 3 {
		t.Fatalf("expected term 3 after rollback, got %d", node.currentTerm)
	}

	if node.votedFor != "node1" {
		t.Fatalf("expected previous vote node1, got %q", node.votedFor)
	}
}

func TestAppendEntriesRestoresLogOnPersistenceFailure(t *testing.T) {
	node := NewNode("node1", []string{"node2"})

	node.currentTerm = 1
	node.log = []LogEntry{
		{
			Index:   1,
			Term:    1,
			Command: []byte("old-command"),
		},
	}

	node.persister = &failingPersister{
		failSave: true,
	}

	reply := node.AppendEntries(AppendEntriesArgs{
		Term:         1,
		LeaderID:     "node2",
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		Entries: []LogEntry{
			{
				Index:   2,
				Term:    1,
				Command: []byte("new-command"),
			},
		},
	})

	if reply.Success {
		t.Fatal("expected AppendEntries to fail")
	}

	if len(node.log) != 1 {
		t.Fatalf("expected 1 log entry after rollback, got %d", len(node.log))
	}

	if string(node.log[0].Command) != "old-command" {
		t.Fatal("original log entry was not restored")
	}
}

func TestRequestVoteRestoresStateOnHigherTermPersistenceFailure(t *testing.T) {
	node := NewNode("node1", []string{"node2"})

	node.currentTerm = 3
	node.votedFor = "node1"
	node.state = Candidate
	node.votesReceived = map[string]bool{
		"node1": true,
	}

	node.persister = &failingPersister{
		failSave: true,
	}

	reply := node.RequestVote(RequestVoteArgs{
		Term:         4,
		CandidateID:  "node2",
		LastLogIndex: 0,
		LastLogTerm:  0,
	})

	if reply.VoteGranted {
		t.Fatal("expected vote to be rejected")
	}

	if node.currentTerm != 3 {
		t.Fatalf("expected term 3 after rollback, got %d", node.currentTerm)
	}

	if node.votedFor != "node1" {
		t.Fatalf("expected previous vote node1, got %q", node.votedFor)
	}

	if node.state != Candidate {
		t.Fatalf("expected Candidate after rollback, got %v", node.state)
	}

	if len(node.votesReceived) != 1 || !node.votesReceived["node1"] {
		t.Fatal("votesReceived was not restored")
	}
}

func TestRequestVoteRestoresVoteOnPersistenceFailure(t *testing.T) {
	node := NewNode("node1", []string{"node2"})

	node.currentTerm = 3
	node.votedFor = ""

	node.persister = &failingPersister{
		failSave: true,
	}

	reply := node.RequestVote(RequestVoteArgs{
		Term:         3,
		CandidateID:  "node2",
		LastLogIndex: 0,
		LastLogTerm:  0,
	})

	if reply.VoteGranted {
		t.Fatal("expected vote to be rejected")
	}

	if node.votedFor != "" {
		t.Fatalf("expected empty vote after rollback, got %q", node.votedFor)
	}
}

func TestRecordVoteRestoresStateOnPersistenceFailure(t *testing.T) {
	node := NewNode("node1", []string{"node2"})

	node.currentTerm = 3
	node.votedFor = "node1"
	node.state = Candidate
	node.votesReceived = map[string]bool{
		"node1": true,
		"node2": true,
	}

	node.persister = &failingPersister{
		failSave: true,
	}

	if node.RecordVote(4, "node2") {
		t.Fatal("expected RecordVote to fail")
	}

	if node.currentTerm != 3 {
		t.Fatalf("expected term 3 after rollback, got %d", node.currentTerm)
	}

	if node.votedFor != "node1" {
		t.Fatalf("expected previous vote node1, got %q", node.votedFor)
	}

	if node.state != Candidate {
		t.Fatalf("expected Candidate after rollback, got %v", node.state)
	}

	if len(node.votesReceived) != 2 ||
		!node.votesReceived["node1"] ||
		!node.votesReceived["node2"] {
		t.Fatal("votesReceived was not restored")
	}
}

func TestRecordVoteRestartsHeartbeatAfterPersistenceFailure(t *testing.T) {
	node := NewNode("node1", []string{"node2"})
	node.state = Leader
	node.currentTerm = 3
	node.started = true

	node.mu.Lock()
	node.startHeartbeatLocked()
	originalStop := node.heartbeatStop
	node.mu.Unlock()

	if originalStop == nil {
		t.Fatal("expected leader heartbeat to start")
	}

	node.persister = &failingPersister{
		failSave: true,
	}

	if node.RecordVote(4, "node2") {
		t.Fatal("expected RecordVote to fail")
	}

	node.mu.Lock()
	defer node.mu.Unlock()

	if node.state != Leader {
		t.Fatalf("expected Leader after rollback, got %v", node.state)
	}

	if node.heartbeatStop == nil {
		t.Fatal("expected heartbeat to restart after rollback")
	}

	if node.heartbeatStop != originalStop {

		t.Fatal("expected a new heartbeat channel after rollback")
	}

	node.stopHeartbeatLocked()
}
