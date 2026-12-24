package raft

import (
	"context"
	"errors"
	"testing"
	"time"
)

type readIndexTestTransport struct {
	appendEntriesFunc func(
		targetID string,
		args AppendEntriesArgs,
	) (AppendEntriesReply, error)
}

func (t *readIndexTestTransport) RequestVote(
	targetID string,
	args RequestVoteArgs,
) (RequestVoteReply, error) {
	return RequestVoteReply{}, nil
}

func (t *readIndexTestTransport) AppendEntries(
	targetID string,
	args AppendEntriesArgs,
) (AppendEntriesReply, error) {
	return t.appendEntriesFunc(targetID, args)
}

// Creates a leader with one committed entry from its current term.
func newReadIndexTestLeader(
	peers []string,
	transport Transport,
) *Node {
	node := NewNode("node1", peers)

	node.mu.Lock()
	node.state = Leader
	node.currentTerm = 2
	node.log = []LogEntry{
		{
			Index:   1,
			Term:    2,
			Command: []byte("test-command"),
		},
	}
	node.commitIndex = 1
	node.lastApplied = 1
	node.transport = transport
	node.mu.Unlock()

	return node
}

func TestReadIndexSingleNode(t *testing.T) {
	node := newReadIndexTestLeader(nil, nil)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		time.Second,
	)
	defer cancel()

	index, err := node.ReadIndex(ctx)
	if err != nil {
		t.Fatalf("ReadIndex failed: %v", err)
	}

	if index != 1 {
		t.Fatalf("expected read index 1, got %d", index)
	}
}

func TestReadIndexWithMajority(t *testing.T) {
	transport := &readIndexTestTransport{
		appendEntriesFunc: func(
			targetID string,
			args AppendEntriesArgs,
		) (AppendEntriesReply, error) {
			if args.PrevLogIndex != 0 {
				t.Errorf("expected PrevLogIndex 0, got %d", args.PrevLogIndex)
			}

			if args.LeaderCommit != 0 {
				t.Errorf("expected LeaderCommit 0, got %d", args.LeaderCommit)
			}

			return AppendEntriesReply{
				Term:    args.Term,
				Success: true,
			}, nil
		},
	}

	node := newReadIndexTestLeader(
		[]string{"node2", "node3"},
		transport,
	)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		time.Second,
	)
	defer cancel()

	index, err := node.ReadIndex(ctx)
	if err != nil {
		t.Fatalf("ReadIndex failed: %v", err)
	}

	if index != 1 {
		t.Fatalf("expected read index 1, got %d", index)
	}
}

func TestReadIndexWithoutMajority(t *testing.T) {
	transport := &readIndexTestTransport{
		appendEntriesFunc: func(
			targetID string,
			args AppendEntriesArgs,
		) (AppendEntriesReply, error) {
			return AppendEntriesReply{
				Term:    args.Term,
				Success: false,
			}, nil
		},
	}

	node := newReadIndexTestLeader(
		[]string{"node2", "node3"},
		transport,
	)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		time.Second,
	)
	defer cancel()

	_, err := node.ReadIndex(ctx)

	if !errors.Is(err, ErrNoQuorum) {
		t.Fatalf("expected ErrNoQuorum, got %v", err)
	}
}

func TestReadIndexWithoutCurrentTermCommit(t *testing.T) {
	node := NewNode("node1", nil)

	node.mu.Lock()
	node.state = Leader
	node.currentTerm = 2
	node.log = []LogEntry{
		{
			Index:   1,
			Term:    1,
			Command: []byte("old-term-command"),
		},
	}
	node.commitIndex = 1
	node.lastApplied = 1
	node.mu.Unlock()

	ctx, cancel := context.WithTimeout(
		context.Background(),
		time.Second,
	)
	defer cancel()

	_, err := node.ReadIndex(ctx)

	if !errors.Is(err, ErrNoCommittedEntry) {
		t.Fatalf("expected ErrNoCommittedEntry, got %v", err)
	}
}

func TestReadIndexHigherTermResponse(t *testing.T) {
	transport := &readIndexTestTransport{
		appendEntriesFunc: func(
			targetID string,
			args AppendEntriesArgs,
		) (AppendEntriesReply, error) {
			return AppendEntriesReply{
				Term:    args.Term + 1,
				Success: false,
			}, nil
		},
	}

	node := newReadIndexTestLeader(
		[]string{"node2", "node3"},
		transport,
	)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		time.Second,
	)
	defer cancel()

	_, err := node.ReadIndex(ctx)

	if !errors.Is(err, ErrNotLeader) {
		t.Fatalf("expected ErrNotLeader, got %v", err)
	}

	node.mu.Lock()
	defer node.mu.Unlock()

	if node.state != Follower {
		t.Fatalf("expected Follower after higher term, got %v", node.state)
	}

	if node.currentTerm != 3 {
		t.Fatalf("expected term 3, got %d", node.currentTerm)
	}
}
