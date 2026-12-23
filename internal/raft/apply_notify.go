package raft

import (
	"bytes"
	"errors"
)

var ErrProposalReplaced = errors.New("proposed log entry was replaced")

// ApplyNotifications returns a channel that signals when
// one or more committed entries have been applied.
func (n *Node) ApplyNotifications() <-chan struct{} {
	return n.applyNotify
}

// LastAppliedIndex returns the highest log index applied
// to the state machine.
func (n *Node) LastAppliedIndex() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.lastApplied
}

// IsLogEntryCurrent verifies that a log entry still matches
// the expected term and command.
func (n *Node) IsLogEntryCurrent(
	index uint64,
	term uint64,
	command []byte,
) bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	position := n.findLogEntry(index)
	if position == -1 {
		return false
	}

	entry := n.log[position]

	return entry.Term == term &&
		bytes.Equal(entry.Command, command)
}

// CheckProposalStatus atomically checks whether a proposal
// was applied, replaced, or lost its leadership.
func (n *Node) CheckProposalStatus(
	index uint64,
	term uint64,
	command []byte,
) (bool, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	position := n.findLogEntry(index)

	if position == -1 {
		return false, ErrProposalReplaced
	}

	entry := n.log[position]

	if entry.Term != term || !bytes.Equal(entry.Command, command) {
		return false, ErrProposalReplaced
	}

	// Applied entries are successful even if leadership
	// changed immediately afterwards.
	if n.lastApplied >= index {
		return true, nil
	}

	// The proposal is still pending, but this node lost leadership.
	if n.stopped || n.state != Leader || n.currentTerm != term {
		return false, ErrNotLeader
	}

	return false, nil
}
