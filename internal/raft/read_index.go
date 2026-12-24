package raft

import (
	"context"
	"errors"
)

var (
	ErrNoQuorum         = errors.New("read index: failed to obtain quorum")
	ErrNoCommittedEntry = errors.New("read index: no committed entry from current term")
)

// ReadIndex confirms that this node is still the leader by obtaining
// fresh acknowledgements from a majority of the cluster.
//
// It returns the commit index after quorum confirmation.
// The caller must wait until LastAppliedIndex() >= returned index
// before reading from the state machine.
func (n *Node) ReadIndex(ctx context.Context) (uint64, error) {
	if ctx == nil {
		return 0, errors.New("read index: context cannot be nil")
	}

	if err := ctx.Err(); err != nil {
		return 0, err
	}

	n.mu.Lock()

	if n.stopped || n.state != Leader {
		n.mu.Unlock()
		return 0, ErrNotLeader
	}

	term := n.currentTerm

	// A leader must have committed an entry from its current term
	// before it can safely serve linearizable reads.
	if !n.hasCommittedCurrentTermEntryLocked() {
		n.mu.Unlock()
		return 0, ErrNoCommittedEntry
	}

	peers := append([]string(nil), n.peers...)
	transport := n.transport

	n.mu.Unlock()

	// A single-node cluster already has a majority.
	if len(peers) == 0 {
		return n.confirmReadIndex(term)
	}

	if transport == nil {
		return 0, ErrTransportUnavailable
	}

	type heartbeatResult struct {
		peerID string
		reply  AppendEntriesReply
		err    error
	}

	results := make(chan heartbeatResult, len(peers))

	// Send fresh heartbeat requests to all peers concurrently.
	for _, peerID := range peers {
		go func(id string) {
			args := AppendEntriesArgs{
				Term:         term,
				LeaderID:     n.id,
				PrevLogIndex: 0,
				PrevLogTerm:  0,
				Entries:      nil,
				LeaderCommit: 0,
			}

			reply, err := transport.AppendEntries(id, args)

			results <- heartbeatResult{
				peerID: id,
				reply:  reply,
				err:    err,
			}
		}(peerID)
	}

	majority := (len(peers)+1)/2 + 1
	acknowledgements := 1 // The leader itself counts as one vote.

	for range peers {
		select {
		case <-ctx.Done():
			return 0, ctx.Err()

		case result := <-results:
			if result.err != nil {
				continue
			}

			if result.reply.Term > term {
				n.RecordVote(result.reply.Term, result.peerID)
				return 0, ErrNotLeader
			}

			if result.reply.Success {
				acknowledgements++

				if acknowledgements >= majority {
					return n.confirmReadIndex(term)
				}
			}
		}
	}

	return 0, ErrNoQuorum
}

// hasCommittedCurrentTermEntryLocked checks whether the latest
// committed entry belongs to the current term.
// Caller must hold n.mu.
func (n *Node) hasCommittedCurrentTermEntryLocked() bool {
	if n.commitIndex == 0 {
		return false
	}

	position := n.findLogEntry(n.commitIndex)
	if position == -1 {
		return false
	}

	return n.log[position].Term == n.currentTerm
}

// confirmReadIndex verifies that leadership has not changed and
// returns the latest commit index.
func (n *Node) confirmReadIndex(term uint64) (uint64, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.stopped || n.state != Leader || n.currentTerm != term {
		return 0, ErrNotLeader
	}

	if !n.hasCommittedCurrentTermEntryLocked() {
		return 0, ErrNoCommittedEntry
	}

	return n.commitIndex, nil
}
