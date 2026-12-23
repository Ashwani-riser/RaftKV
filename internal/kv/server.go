package kv

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Ashwani-riser/raftkv/internal/raft"
	"github.com/Ashwani-riser/raftkv/internal/storage"
)

var (
	ErrNilRaftNode     = errors.New("raft node cannot be nil")
	ErrNilStore        = errors.New("storage store cannot be nil")
	ErrInvalidIndex    = errors.New("log index must be greater than zero")
	ErrUnsupportedRead = errors.New("GET operation is not supported yet")
)

// NotLeaderError tells the client which leader this node currently knows.
type NotLeaderError struct {
	LeaderID string
}

func (e *NotLeaderError) Error() string {
	if e.LeaderID == "" {
		return raft.ErrNotLeader.Error()
	}

	return raft.ErrNotLeader.Error() + "; leader hint: " + e.LeaderID
}

func (e *NotLeaderError) Unwrap() error {
	return raft.ErrNotLeader
}

// KVServer connects the Raft node with the storage engine.
type KVServer struct {
	node  *raft.Node
	store storage.Store

	mu      sync.Mutex
	waiters map[uint64]chan struct{}
}

// NewKVServer creates a KVServer and registers it as Raft's state machine.
func NewKVServer(node *raft.Node, store storage.Store) (*KVServer, error) {
	if node == nil {
		return nil, ErrNilRaftNode
	}

	if store == nil {
		return nil, ErrNilStore
	}

	server := &KVServer{
		node:    node,
		store:   store,
		waiters: make(map[uint64]chan struct{}),
	}

	if err := node.SetStateMachine(server); err != nil {
		return nil, err
	}

	go server.applyNotificationLoop()

	return server, nil
}

// Put applies a committed PUT command to storage.
func (s *KVServer) Put(key, value string) error {
	return s.store.Put(key, value)
}

// Delete applies a committed DELETE command to storage.
func (s *KVServer) Delete(key string) error {
	return s.store.Delete(key)
}

// ProposeAndWait submits a command through Raft and waits
// until the exact proposed entry is committed and applied.
func (s *KVServer) ProposeAndWait(
	ctx context.Context,
	command Command,
) (uint64, error) {
	if ctx == nil {
		return 0, errors.New("context cannot be nil")
	}

	if err := ctx.Err(); err != nil {
		return 0, err
	}

	if command.Op == OpGet {
		return 0, ErrUnsupportedRead
	}

	data, err := EncodeCommand(command)
	if err != nil {
		return 0, err
	}

	index, term, err := s.node.ProposeWithTerm(data)
	if err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			return 0, &NotLeaderError{
				LeaderID: s.node.GetLeaderID(),
			}
		}

		return 0, err
	}

	if err := s.WaitForProposal(ctx, index, term, data); err != nil {
		return index, err
	}

	return index, nil
}

// registerWaiter registers a waiter for a particular log index.
func (s *KVServer) registerWaiter(index uint64) chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()

	ch := make(chan struct{})
	s.waiters[index] = ch

	if s.node.LastAppliedIndex() >= index {
		delete(s.waiters, index)
		close(ch)
	}

	return ch
}

// removeWaiter removes a waiter without affecting a replacement waiter.
func (s *KVServer) removeWaiter(index uint64, ch chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if current, exists := s.waiters[index]; exists && current == ch {
		delete(s.waiters, index)
	}
}

// WaitForApply waits until the given log index is applied or the context ends.
func (s *KVServer) WaitForApply(ctx context.Context, index uint64) error {
	if index == 0 {
		return ErrInvalidIndex
	}

	ch := s.registerWaiter(index)
	defer s.removeWaiter(index, ch)

	select {
	case <-ch:
		return nil

	case <-ctx.Done():
		select {
		case <-ch:
			return nil
		default:
			return ctx.Err()
		}
	}
}

// WaitForProposal waits until the exact proposed entry is applied,
// replaced, or the node loses leadership.
func (s *KVServer) WaitForProposal(
	ctx context.Context,
	index uint64,
	term uint64,
	command []byte,
) error {
	if index == 0 {
		return ErrInvalidIndex
	}

	ch := s.registerWaiter(index)
	defer s.removeWaiter(index, ch)

	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()

	for {
		applied, err := s.node.CheckProposalStatus(index, term, command)
		if err != nil {
			return err
		}

		if applied {
			return nil
		}

		select {
		case <-ch:
			// Recheck the exact proposal.

		case <-ticker.C:
			// Detect leadership changes.

		case <-ctx.Done():
			applied, err := s.node.CheckProposalStatus(index, term, command)
			if err != nil {
				return err
			}

			if applied {
				return nil
			}

			return ctx.Err()
		}
	}
}

// notifyApplied wakes up waiters whose entries have been applied.
func (s *KVServer) notifyApplied() {
	appliedIndex := s.node.LastAppliedIndex()

	s.mu.Lock()
	defer s.mu.Unlock()

	for index, ch := range s.waiters {
		if index <= appliedIndex {
			close(ch)
			delete(s.waiters, index)
		}
	}
}

// applyNotificationLoop listens for Raft apply notifications.
func (s *KVServer) applyNotificationLoop() {
	for range s.node.ApplyNotifications() {
		s.notifyApplied()
	}
}
