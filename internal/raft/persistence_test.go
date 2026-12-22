package raft

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFilePersisterSaveAndLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.json")

	persister, err := NewFilePersister(path)
	if err != nil {
		t.Fatal(err)
	}

	expected := PersistentState{
		CurrentTerm: 5,
		VotedFor:    "node2",
		Log: []LogEntry{
			{
				Index:   1,
				Term:    2,
				Command: []byte(`{"type":"PUT","key":"name","value":"Ashwani"}`),
			},
		},
	}

	if err := persister.Save(expected); err != nil {
		t.Fatalf("Save() failed: %v", err)
	}

	got, err := persister.Load()
	if err != nil {
		t.Fatalf("Load() failed: %v", err)
	}

	if got.CurrentTerm != expected.CurrentTerm {
		t.Fatalf("term mismatch: got %d, want %d",
			got.CurrentTerm, expected.CurrentTerm)
	}

	if got.VotedFor != expected.VotedFor {
		t.Fatalf("vote mismatch: got %q, want %q",
			got.VotedFor, expected.VotedFor)
	}

	if len(got.Log) != 1 ||
		got.Log[0].Index != 1 ||
		got.Log[0].Term != 2 {
		t.Fatalf("unexpected recovered log: %+v", got.Log)
	}

	if string(got.Log[0].Command) != string(expected.Log[0].Command) {
		t.Fatal("recovered command does not match")
	}
}

func TestNewNodeWithPersistenceRestoresState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.json")

	persister, err := NewFilePersister(path)
	if err != nil {
		t.Fatal(err)
	}

	expected := PersistentState{
		CurrentTerm: 7,
		VotedFor:    "node2",
		Log: []LogEntry{
			{
				Index:   1,
				Term:    3,
				Command: []byte(`{"type":"PUT","key":"language","value":"Go"}`),
			},
		},
	}

	if err := persister.Save(expected); err != nil {
		t.Fatal(err)
	}

	node, err := NewNodeWithPersistence(
		"node1",
		[]string{"node2", "node3"},
		path,
	)
	if err != nil {
		t.Fatalf("node restoration failed: %v", err)
	}

	if node.currentTerm != expected.CurrentTerm {
		t.Fatalf("term mismatch: got %d, want %d",
			node.currentTerm, expected.CurrentTerm)
	}

	if node.votedFor != expected.VotedFor {
		t.Fatalf("vote mismatch: got %q, want %q",
			node.votedFor, expected.VotedFor)
	}

	if len(node.log) != 1 || node.log[0].Index != 1 {
		t.Fatalf("log restoration failed: %+v", node.log)
	}
}

func TestNewNodeWithPersistenceFreshNode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fresh", "node.json")

	node, err := NewNodeWithPersistence(
		"node1",
		[]string{"node2", "node3"},
		path,
	)
	if err != nil {
		t.Fatalf("fresh node creation failed: %v", err)
	}

	if node.currentTerm != 0 {
		t.Fatalf("expected term 0, got %d", node.currentTerm)
	}

	if node.votedFor != "" {
		t.Fatalf("expected empty vote, got %q", node.votedFor)
	}

	if len(node.log) != 0 {
		t.Fatalf("expected empty log, got %+v", node.log)
	}
}

func TestNewNodeWithPersistenceRejectsCorruptFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.json")

	if err := os.WriteFile(path, []byte("invalid-json"), 0644); err != nil {
		t.Fatal(err)
	}

	_, err := NewNodeWithPersistence(
		"node1",
		[]string{"node2"},
		path,
	)

	if err == nil {
		t.Fatal("expected error for corrupt persistence file")
	}
}

func TestRequestVotePersistsGrantedVote(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.json")

	node, err := NewNodeWithPersistence("node1", []string{"node2"}, path)
	if err != nil {
		t.Fatal(err)
	}

	reply := node.RequestVote(RequestVoteArgs{
		Term:         1,
		CandidateID:  "node2",
		LastLogIndex: 0,
		LastLogTerm:  0,
	})

	if !reply.VoteGranted {
		t.Fatal("expected vote to be granted")
	}

	restarted, err := NewNodeWithPersistence("node1", []string{"node2"}, path)
	if err != nil {
		t.Fatal(err)
	}

	if restarted.votedFor != "node2" {
		t.Fatalf("expected recovered vote node2, got %q",
			restarted.votedFor)
	}

	secondVote := restarted.RequestVote(RequestVoteArgs{
		Term:        1,
		CandidateID: "another-node",
	})

	if secondVote.VoteGranted {
		t.Fatal("node granted a second vote in the same term")
	}
}
