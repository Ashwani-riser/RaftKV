package raft

import (
	"errors"
	"fmt"
)

// Persister defines the persistence operations required by a Raft node.
type Persister interface {
	Save(state PersistentState) error
	Load() (PersistentState, error)
}

// NewNodeWithPersistence creates a Raft node and restores its persistent state.
func NewNodeWithPersistence(
	id string,
	peers []string,
	persistencePath string,
) (*Node, error) {
	if id == "" {
		return nil, errors.New("node ID cannot be empty")
	}

	persister, err := NewFilePersister(persistencePath)
	if err != nil {
		return nil, fmt.Errorf("create Raft persister: %w", err)
	}

	node := NewNode(id, peers)
	node.persister = persister

	state, err := persister.Load()
	if err != nil {
		if errors.Is(err, ErrNoPersistentState) {
			// First startup: no previous state exists.
			return node, nil
		}

		return nil, fmt.Errorf("restore Raft state: %w", err)
	}

	node.currentTerm = state.CurrentTerm
	node.votedFor = state.VotedFor

	node.log = make([]LogEntry, len(state.Log))
	for i, entry := range state.Log {
		node.log[i] = entry
		node.log[i].Command = append([]byte(nil), entry.Command...)
	}

	return node, nil
}

// persistLocked saves the node's persistent state.
// Caller must hold n.mu.
func (n *Node) persistLocked() error {
	if n.persister == nil {
		return nil
	}

	state := PersistentState{
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
		Log:         n.log,
	}

	if err := n.persister.Save(state); err != nil {
		n.persistenceErr = fmt.Errorf("persist Raft state: %w", err)
		return n.persistenceErr
	}

	n.persistenceErr = nil
	return nil
}

// PersistenceError returns the latest persistence error.
func (n *Node) PersistenceError() error {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.persistenceErr
}
