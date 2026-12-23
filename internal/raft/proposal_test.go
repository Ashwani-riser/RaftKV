package raft

import (
	"bytes"
	"errors"
	"testing"
)

func TestProposeAppendsEntry(t *testing.T) {
	node := NewNode("leader", []string{"follower"})

	node.mu.Lock()
	node.state = Leader
	node.currentTerm = 2
	node.mu.Unlock()

	command := []byte("test-command")

	index, err := node.Propose(command)
	if err != nil {
		t.Fatal(err)
	}

	if index != 1 {
		t.Fatalf("expected index 1, got %d", index)
	}

	node.mu.Lock()
	defer node.mu.Unlock()

	if len(node.log) != 1 {
		t.Fatalf("expected 1 log entry, got %d", len(node.log))
	}

	if !bytes.Equal(node.log[0].Command, command) {
		t.Fatal("stored command does not match")
	}

	if node.log[0].Term != 2 {
		t.Fatalf("expected term 2, got %d", node.log[0].Term)
	}
}

func TestProposeRejectsFollower(t *testing.T) {
	node := NewNode("follower", nil)

	_, err := node.Propose([]byte("test-command"))

	if !errors.Is(err, ErrNotLeader) {
		t.Fatalf("expected ErrNotLeader, got %v", err)
	}
}

func TestProposeRejectsEmptyCommand(t *testing.T) {
	node := NewNode("leader", nil)

	node.mu.Lock()
	node.state = Leader
	node.mu.Unlock()

	_, err := node.Propose(nil)

	if err == nil {
		t.Fatal("expected error for empty command")
	}
}

func TestProposeRollsBackOnPersistenceFailure(t *testing.T) {
	node := NewNode("leader", nil)

	node.mu.Lock()
	node.state = Leader
	node.currentTerm = 1
	node.persister = &failingPersister{failSave: true}
	node.mu.Unlock()

	_, err := node.Propose([]byte("test-command"))

	if err == nil {
		t.Fatal("expected persistence error")
	}

	node.mu.Lock()
	defer node.mu.Unlock()

	if len(node.log) != 0 {
		t.Fatalf("expected empty log after rollback, got %d entries", len(node.log))
	}
}
