package raft

import (
	"errors"
	"sync"
	"time"
)

var (
	ErrNodeNotFound     = errors.New("raft node not found")
	ErrMessageDropped   = errors.New("raft message dropped")
	ErrNetworkPartition = errors.New("raft network partition")
)

type InMemoryTransport struct {
	mu    sync.RWMutex
	nodes map[string]*Node

	// Fault simulation settings.
	dropped map[string]bool
	delays  map[string]time.Duration
	blocked map[string]map[string]bool
}

func NewInMemoryTransport() *InMemoryTransport {
	return &InMemoryTransport{
		nodes:   make(map[string]*Node),
		dropped: make(map[string]bool),
		delays:  make(map[string]time.Duration),
		blocked: make(map[string]map[string]bool),
	}
}

func (t *InMemoryTransport) RegisterNode(node *Node) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.nodes[node.id] = node
}

// DropMessages enables or disables incoming message drops for a node.
func (t *InMemoryTransport) DropMessages(nodeID string, drop bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if drop {
		t.dropped[nodeID] = true
	} else {
		delete(t.dropped, nodeID)
	}
}

// SetDelay configures the delivery delay for messages sent to a node.
func (t *InMemoryTransport) SetDelay(nodeID string, delay time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if delay <= 0 {
		delete(t.delays, nodeID)
		return
	}

	t.delays[nodeID] = delay
}

// SetPartition blocks or restores communication between two nodes.
// The partition is bidirectional.
func (t *InMemoryTransport) SetPartition(nodeA, nodeB string, blocked bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if blocked {
		if t.blocked[nodeA] == nil {
			t.blocked[nodeA] = make(map[string]bool)
		}
		if t.blocked[nodeB] == nil {
			t.blocked[nodeB] = make(map[string]bool)
		}

		t.blocked[nodeA][nodeB] = true
		t.blocked[nodeB][nodeA] = true
		return
	}

	delete(t.blocked[nodeA], nodeB)
	delete(t.blocked[nodeB], nodeA)

	if len(t.blocked[nodeA]) == 0 {
		delete(t.blocked, nodeA)
	}
	if len(t.blocked[nodeB]) == 0 {
		delete(t.blocked, nodeB)
	}
}

// HealAll removes all configured network faults.
func (t *InMemoryTransport) HealAll() {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.dropped = make(map[string]bool)
	t.delays = make(map[string]time.Duration)
	t.blocked = make(map[string]map[string]bool)
}

// getTarget checks network faults and returns the target node.
func (t *InMemoryTransport) getTarget(
	fromID string,
	targetID string,
) (*Node, time.Duration, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	target, exists := t.nodes[targetID]
	if !exists {
		return nil, 0, ErrNodeNotFound
	}

	if t.dropped[targetID] {
		return nil, 0, ErrMessageDropped
	}

	if t.blocked[fromID] != nil && t.blocked[fromID][targetID] {
		return nil, 0, ErrNetworkPartition
	}

	return target, t.delays[targetID], nil
}

func (t *InMemoryTransport) RequestVote(
	targetID string,
	args RequestVoteArgs,
) (RequestVoteReply, error) {
	target, delay, err := t.getTarget(args.CandidateID, targetID)
	if err != nil {
		return RequestVoteReply{}, err
	}

	if delay > 0 {
		time.Sleep(delay)
	}

	return target.RequestVote(args), nil
}

func (t *InMemoryTransport) AppendEntries(
	targetID string,
	args AppendEntriesArgs,
) (AppendEntriesReply, error) {
	target, delay, err := t.getTarget(args.LeaderID, targetID)
	if err != nil {
		return AppendEntriesReply{}, err
	}

	if delay > 0 {
		time.Sleep(delay)
	}

	return target.AppendEntries(args), nil
}

var _ Transport = (*InMemoryTransport)(nil)
