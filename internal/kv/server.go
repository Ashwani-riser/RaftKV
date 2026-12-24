package kv

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Ashwani-riser/raftkv/internal/raft"
	"github.com/Ashwani-riser/raftkv/internal/storage"
)

var (
	ErrNilRaftNode       = errors.New("raft node cannot be nil")
	ErrNilStore          = errors.New("storage store cannot be nil")
	ErrInvalidIndex      = errors.New("log index must be greater than zero")
	ErrUnsupportedRead   = errors.New("GET operation is not supported yet")
	ErrStaleRequest      = errors.New("request sequence is older than last applied sequence")
	ErrSequenceConflict  = errors.New("same sequence number used for different command")
	ErrInvalidClientInfo = errors.New("client ID and sequence must be provided together")
)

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

// clientState stores the latest successfully applied request for a client.
type clientState struct {
	lastSeq     uint64
	lastCommand raft.Command
}

// KVServer connects the Raft node with the storage engine.
type KVServer struct {
	node  *raft.Node
	store storage.Store

	mu      sync.Mutex
	waiters map[uint64]chan struct{}

	dedupMu sync.Mutex
	clients map[string]clientState
}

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
		clients: make(map[string]clientState),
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

// ApplyCommand applies a complete committed command with deduplication.
func (s *KVServer) ApplyCommand(command raft.Command) error {
	// Backward compatibility for older commands without client metadata.
	if command.ClientID == "" && command.Seq == 0 {
		return s.applyOperation(command)
	}

	if command.ClientID == "" || command.Seq == 0 {
		return ErrInvalidClientInfo
	}

	// GET is no longer proposed through the Raft log.
	// Keep this branch for compatibility with older log entries.
	if command.Type == "GET" {
		return nil
	}

	s.dedupMu.Lock()
	defer s.dedupMu.Unlock()

	state, exists := s.clients[command.ClientID]

	if exists {
		if command.Seq < state.lastSeq {
			return ErrStaleRequest
		}

		if command.Seq == state.lastSeq {
			if command.Type != state.lastCommand.Type ||
				command.Key != state.lastCommand.Key ||
				command.Value != state.lastCommand.Value {
				return ErrSequenceConflict
			}

			// Exact duplicate: operation was already applied.
			return nil
		}
	}

	// Execute only a new request.
	if err := s.applyOperation(command); err != nil {
		return err
	}

	// Advance sequence only after successful storage operation.
	s.clients[command.ClientID] = clientState{
		lastSeq:     command.Seq,
		lastCommand: command,
	}

	return nil
}

// applyOperation performs the actual storage operation.
func (s *KVServer) applyOperation(command raft.Command) error {
	switch command.Type {
	case "PUT":
		return s.store.Put(command.Key, command.Value)

	case "DELETE":
		return s.store.Delete(command.Key)

	case "GET":
		// Compatibility with older GET log entries.
		return nil

	default:
		return fmt.Errorf("unsupported command type %q", command.Type)
	}
}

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

// Get performs a linearizable read using Raft ReadIndex.
// It does not append a GET command to the Raft log.
func (s *KVServer) Get(
	ctx context.Context,
	key string,
	_ string,
	_ uint64,
) (string, error) {
	if ctx == nil {
		return "", errors.New("context cannot be nil")
	}

	if err := ctx.Err(); err != nil {
		return "", err
	}

	if key == "" {
		return "", errors.New("key cannot be empty")
	}

	// Obtain a fresh quorum-confirmed read index.
	readIndex, err := s.node.ReadIndex(ctx)
	if err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			return "", &NotLeaderError{
				LeaderID: s.node.GetLeaderID(),
			}
		}

		return "", err
	}

	// Ensure all committed entries up to readIndex have
	// been applied to the local state machine.
	if err := s.WaitForApply(ctx, readIndex); err != nil {
		return "", err
	}

	// The local store is now safe to read.
	return s.store.Get(key)
}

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

func (s *KVServer) removeWaiter(index uint64, ch chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if current, exists := s.waiters[index]; exists && current == ch {
		delete(s.waiters, index)
	}
}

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

func (s *KVServer) applyNotificationLoop() {
	for range s.node.ApplyNotifications() {
		s.notifyApplied()
	}
}
