package raft

import (
	"errors"
	"sync"
)

var ErrNodeNotFound = errors.New("raft node not found")

type InMemoryTransport struct {
	mu    sync.RWMutex
	nodes map[string]*Node
}

func NewInMemoryTransport() *InMemoryTransport {
	return &InMemoryTransport{
		nodes: make(map[string]*Node),
	}
}

func (t *InMemoryTransport) RegisterNode(node *Node) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.nodes[node.id] = node
}

func (t *InMemoryTransport) RequestVote(
	targetID string,
	args RequestVoteArgs,
) (RequestVoteReply, error) {
	t.mu.RLock()
	target, exists := t.nodes[targetID]
	t.mu.RUnlock()

	if !exists {
		return RequestVoteReply{}, ErrNodeNotFound
	}

	return target.RequestVote(args), nil
}

// AppendEntries forwards a leader heartbeat to the target node.
func (t *InMemoryTransport) AppendEntries(
	targetID string,
	args AppendEntriesArgs,
) (AppendEntriesReply, error) {
	t.mu.RLock()
	target, exists := t.nodes[targetID]
	t.mu.RUnlock()

	if !exists {
		return AppendEntriesReply{}, ErrNodeNotFound
	}

	return target.AppendEntries(args), nil
}

var _ Transport = (*InMemoryTransport)(nil)
