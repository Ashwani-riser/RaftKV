package raft

import "errors"

var ErrNotLeader = errors.New("request rejected: node is not the leader")

// Propose appends a client command to the leader's Raft log.
//
// It returns the assigned log index. Returning successfully does not mean
// the command has been committed.
func (n *Node) Propose(command []byte) (uint64, error) {
	index, _, err := n.ProposeWithTerm(command)
	return index, err
}

// ProposeWithTerm appends a command and returns its log index and term.
//
// Index and term are captured atomically while holding the Node mutex.
func (n *Node) ProposeWithTerm(command []byte) (uint64, uint64, error) {
	if len(command) == 0 {
		return 0, 0, errors.New("command cannot be empty")
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.stopped || n.state != Leader {
		return 0, 0, ErrNotLeader
	}

	index := n.lastLogIndexLocked() + 1
	term := n.currentTerm

	entry := LogEntry{
		Index:   index,
		Term:    term,
		Command: append([]byte(nil), command...),
	}

	n.log = append(n.log, entry)

	// Persist before considering the proposal accepted.
	if err := n.persistLocked(); err != nil {
		n.log = n.log[:len(n.log)-1]
		return 0, 0, err
	}

	// A single-node cluster can commit its own entry immediately.
	if len(n.peers) == 0 {
		if err := n.advanceCommitIndexLocked(); err != nil {
			return index, term, err
		}
	}

	return index, term, nil
}
