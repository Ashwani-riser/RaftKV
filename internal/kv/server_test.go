package kv

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Ashwani-riser/raftkv/internal/raft"
	"github.com/Ashwani-riser/raftkv/internal/storage"
)

func newTestKVServer(t *testing.T) (*KVServer, *raft.Node, storage.Store) {
	t.Helper()

	node := raft.NewNode("node1", []string{"node2"})
	store := storage.NewInMemoryStore()

	server, err := NewKVServer(node, store)
	if err != nil {
		t.Fatalf("NewKVServer failed: %v", err)
	}

	return server, node, store
}

// Creates a single-node cluster and elects node1 as leader.
func newTestLeaderKVServer(t *testing.T) (*KVServer, storage.Store) {
	t.Helper()

	node := raft.NewNode("node1", nil)
	store := storage.NewInMemoryStore()

	server, err := NewKVServer(node, store)
	if err != nil {
		t.Fatalf("NewKVServer failed: %v", err)
	}

	if won := node.RunElection(); !won {
		t.Fatal("single-node election failed")
	}

	return server, store
}

func appendTestEntry(t *testing.T, node *raft.Node, index uint64) {
	t.Helper()

	reply := node.AppendEntries(raft.AppendEntriesArgs{
		Term:     1,
		LeaderID: "node2",
		Entries: []raft.LogEntry{
			{
				Index:   index,
				Term:    1,
				Command: []byte(`{"type":"PUT","key":"name","value":"Ashwani"}`),
			},
		},
		LeaderCommit: index,
	})

	if !reply.Success {
		t.Fatal("AppendEntries failed")
	}
}

func waitForWaiter(t *testing.T, server *KVServer, index uint64) {
	t.Helper()

	deadline := time.Now().Add(time.Second)

	for time.Now().Before(deadline) {
		server.mu.Lock()
		_, exists := server.waiters[index]
		server.mu.Unlock()

		if exists {
			return
		}

		time.Sleep(time.Millisecond)
	}

	t.Fatal("waiter was not registered")
}

func TestWaitForApplyAlreadyApplied(t *testing.T) {
	server, node, store := newTestKVServer(t)

	appendTestEntry(t, node, 1)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	if err := server.WaitForApply(ctx, 1); err != nil {
		t.Fatalf("WaitForApply failed: %v", err)
	}

	value, err := store.Get("name")
	if err != nil {
		t.Fatalf("store.Get failed: %v", err)
	}

	if value != "Ashwani" {
		t.Fatalf("expected Ashwani, got %s", value)
	}
}

func TestWaitForApplyNotification(t *testing.T) {
	server, node, _ := newTestKVServer(t)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	result := make(chan error, 1)

	go func() {
		result <- server.WaitForApply(ctx, 1)
	}()

	waitForWaiter(t, server, 1)

	appendTestEntry(t, node, 1)

	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("WaitForApply failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("waiter was not notified")
	}
}

func TestWaitForApplyTimeout(t *testing.T) {
	server, _, _ := newTestKVServer(t)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	err := server.WaitForApply(ctx, 10)

	if err != context.DeadlineExceeded {
		t.Fatalf("expected context deadline exceeded, got %v", err)
	}
}

func TestWaitForApplyCleansUpWaiter(t *testing.T) {
	server, _, _ := newTestKVServer(t)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	_ = server.WaitForApply(ctx, 10)

	server.mu.Lock()
	defer server.mu.Unlock()

	if _, exists := server.waiters[10]; exists {
		t.Fatal("waiter was not cleaned up after timeout")
	}
}

// Tests successful PUT through Raft and storage.
func TestProposeAndWaitPut(t *testing.T) {
	server, store := newTestLeaderKVServer(t)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	command := Command{
		Op:       OpPut,
		Key:      "name",
		Value:    "Ashwani",
		ClientID: "client1",
		Seq:      1,
	}

	index, err := server.ProposeAndWait(ctx, command)
	if err != nil {
		t.Fatalf("ProposeAndWait PUT failed: %v", err)
	}

	if index == 0 {
		t.Fatal("expected a valid log index")
	}

	value, err := store.Get("name")
	if err != nil {
		t.Fatalf("store.Get failed: %v", err)
	}

	if value != "Ashwani" {
		t.Fatalf("expected Ashwani, got %s", value)
	}
}

// Tests successful DELETE through Raft and storage.
func TestProposeAndWaitDelete(t *testing.T) {
	server, store := newTestLeaderKVServer(t)

	if err := store.Put("name", "Ashwani"); err != nil {
		t.Fatalf("initial store.Put failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	command := Command{
		Op:       OpDelete,
		Key:      "name",
		ClientID: "client1",
		Seq:      1,
	}

	index, err := server.ProposeAndWait(ctx, command)
	if err != nil {
		t.Fatalf("ProposeAndWait DELETE failed: %v", err)
	}

	if index == 0 {
		t.Fatal("expected a valid log index")
	}

	_, err = store.Get("name")
	if err == nil {
		t.Fatal("expected key to be deleted, but it still exists")
	}
}

// GET is not supported by the current state machine.
func TestProposeAndWaitGet(t *testing.T) {
	server, store := newTestLeaderKVServer(t)

	if err := store.Put("name", "Ashwani"); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	command := Command{
		Op:       OpGet,
		Key:      "name",
		ClientID: "client1",
		Seq:      1,
	}

	index, err := server.ProposeAndWait(ctx, command)
	if err != nil {
		t.Fatalf("ProposeAndWait GET failed: %v", err)
	}

	if index == 0 {
		t.Fatal("expected a valid log index")
	}
}

func TestKVServerGet(t *testing.T) {
	server, _ := newTestLeaderKVServer(t)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	// Commit a write through Raft before performing a linearizable read.
	command := Command{
		Op:       OpPut,
		Key:      "name",
		Value:    "Ashwani",
		ClientID: "client1",
		Seq:      1,
	}

	if _, err := server.ProposeAndWait(ctx, command); err != nil {
		t.Fatalf("ProposeAndWait PUT failed: %v", err)
	}

	value, err := server.Get(ctx, "name", "client1", 2)
	if err != nil {
		t.Fatalf("KVServer.Get failed: %v", err)
	}

	if value != "Ashwani" {
		t.Fatalf("expected Ashwani, got %s", value)
	}
}

func TestKVServerGetMissingKey(t *testing.T) {
	server, _ := newTestLeaderKVServer(t)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	// Commit a current-term entry so ReadIndex can safely serve the read.
	command := Command{
		Op:       OpPut,
		Key:      "existing",
		Value:    "value",
		ClientID: "client1",
		Seq:      1,
	}

	if _, err := server.ProposeAndWait(ctx, command); err != nil {
		t.Fatalf("ProposeAndWait PUT failed: %v", err)
	}

	_, err := server.Get(ctx, "missing", "client1", 2)

	if !errors.Is(err, storage.ErrKeyNotFound) {
		t.Fatalf("expected ErrKeyNotFound, got %v", err)
	}
}

func TestGETDoesNotModifyDeduplicationState(t *testing.T) {
	server, _ := newTestLeaderKVServer(t)

	command := raft.Command{
		Type:     "GET",
		Key:      "name",
		ClientID: "client1",
		Seq:      1,
	}

	if err := server.ApplyCommand(command); err != nil {
		t.Fatalf("GET ApplyCommand failed: %v", err)
	}

	server.dedupMu.Lock()
	_, exists := server.clients["client1"]
	server.dedupMu.Unlock()

	if exists {
		t.Fatal("GET should not modify write deduplication state")
	}
}

// Invalid commands must be rejected before reaching Raft.
func TestProposeAndWaitRejectsInvalidCommand(t *testing.T) {
	server, _ := newTestLeaderKVServer(t)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	command := Command{
		Op:       Op("INVALID"),
		Key:      "name",
		ClientID: "client1",
		Seq:      1,
	}

	_, err := server.ProposeAndWait(ctx, command)

	if err == nil {
		t.Fatal("expected invalid command error")
	}
}

func TestProposeAndWaitReturnsNotLeaderAfterLeadershipChange(t *testing.T) {
	transport := raft.NewInMemoryTransport()

	node1 := raft.NewNode("node1", []string{"node2"})
	node2 := raft.NewNode("node2", []string{"node1"})

	transport.RegisterNode(node1)
	transport.RegisterNode(node2)

	node1.SetTransport(transport)
	node2.SetTransport(transport)

	defer node1.Stop()
	defer node2.Stop()

	store := storage.NewInMemoryStore()

	server, err := NewKVServer(node1, store)
	if err != nil {
		t.Fatalf("NewKVServer failed: %v", err)
	}

	// Elect node1 as leader.
	if won := node1.RunElection(); !won {
		t.Fatal("node1 election failed")
	}

	// Prevent replication to node2.
	transport.DropMessages("node2", true)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		2*time.Second,
	)
	defer cancel()

	command := Command{
		Op:       OpPut,
		Key:      "name",
		Value:    "Ashwani",
		ClientID: "client1",
		Seq:      1,
	}

	result := make(chan error, 1)

	go func() {
		_, err := server.ProposeAndWait(ctx, command)
		result <- err
	}()

	// Ensure the proposal is waiting for commit.
	waitForWaiter(t, server, 1)

	// A higher-term leader contacts node1.
	reply := node1.AppendEntries(raft.AppendEntriesArgs{
		Term:         2,
		LeaderID:     "node2",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
	})

	if !reply.Success {
		t.Fatal("higher-term AppendEntries was rejected")
	}

	select {
	case err := <-result:
		if !errors.Is(err, raft.ErrNotLeader) {
			t.Fatalf("expected ErrNotLeader, got %v", err)
		}

	case <-time.After(time.Second):
		t.Fatal("pending proposal did not return after leadership change")
	}
}

func TestProposeAndWaitReturnsProposalReplaced(t *testing.T) {
	transport := raft.NewInMemoryTransport()

	node1 := raft.NewNode("node1", []string{"node2"})
	node2 := raft.NewNode("node2", []string{"node1"})

	transport.RegisterNode(node1)
	transport.RegisterNode(node2)

	node1.SetTransport(transport)
	node2.SetTransport(transport)

	defer node1.Stop()
	defer node2.Stop()

	store := storage.NewInMemoryStore()

	server, err := NewKVServer(node1, store)
	if err != nil {
		t.Fatalf("NewKVServer failed: %v", err)
	}

	if won := node1.RunElection(); !won {
		t.Fatal("node1 election failed")
	}

	transport.DropMessages("node2", true)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	command := Command{
		Op:       OpPut,
		Key:      "name",
		Value:    "Ashwani",
		ClientID: "client1",
		Seq:      1,
	}

	result := make(chan error, 1)

	go func() {
		_, err := server.ProposeAndWait(ctx, command)
		result <- err
	}()

	waitForWaiter(t, server, 1)

	// New leader replaces the old uncommitted entry at index 1.
	reply := node1.AppendEntries(raft.AppendEntriesArgs{
		Term:     2,
		LeaderID: "node2",
		Entries: []raft.LogEntry{
			{
				Index:   1,
				Term:    2,
				Command: []byte(`{"type":"PUT","key":"name","value":"NewLeader","client_id":"client2","seq":1}`),
			},
		},
		LeaderCommit: 0,
	})

	if !reply.Success {
		t.Fatal("new leader's AppendEntries was rejected")
	}

	select {
	case err := <-result:
		if !errors.Is(err, raft.ErrProposalReplaced) {
			t.Fatalf("expected ErrProposalReplaced, got %v", err)
		}

	case <-time.After(time.Second):
		t.Fatal("old proposal waiter did not return after log replacement")
	}
}

// A follower should return NotLeaderError with the known leader's ID.
func TestProposeAndWaitReturnsNotLeaderWithLeaderHint(t *testing.T) {
	node := raft.NewNode("node2", []string{"node1"})
	store := storage.NewInMemoryStore()

	server, err := NewKVServer(node, store)
	if err != nil {
		t.Fatalf("NewKVServer failed: %v", err)
	}

	// Teach node2 that node1 is the current leader.
	reply := node.AppendEntries(raft.AppendEntriesArgs{
		Term:         1,
		LeaderID:     "node1",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
	})

	if !reply.Success {
		t.Fatal("leader heartbeat was rejected")
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	command := Command{
		Op:       OpPut,
		Key:      "name",
		Value:    "Ashwani",
		ClientID: "client1",
		Seq:      1,
	}

	_, err = server.ProposeAndWait(ctx, command)
	if err == nil {
		t.Fatal("expected NotLeaderError, got nil")
	}

	var notLeaderErr *NotLeaderError
	if !errors.As(err, &notLeaderErr) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}

	if notLeaderErr.LeaderID != "node1" {
		t.Fatalf("expected leader hint node1, got %q", notLeaderErr.LeaderID)
	}

	if !errors.Is(err, raft.ErrNotLeader) {
		t.Fatalf("expected error to wrap raft.ErrNotLeader, got %v", err)
	}
}

func TestApplyCommandDuplicatePUT(t *testing.T) {
	server, store := newTestLeaderKVServer(t)

	command := raft.Command{
		Type:     "PUT",
		Key:      "name",
		Value:    "Ashwani",
		ClientID: "client1",
		Seq:      1,
	}

	if err := server.ApplyCommand(command); err != nil {
		t.Fatalf("first ApplyCommand failed: %v", err)
	}

	// Retry the exact same command.
	if err := server.ApplyCommand(command); err != nil {
		t.Fatalf("duplicate ApplyCommand failed: %v", err)
	}

	value, err := store.Get("name")
	if err != nil {
		t.Fatalf("store.Get failed: %v", err)
	}

	if value != "Ashwani" {
		t.Fatalf("expected Ashwani, got %s", value)
	}

	server.dedupMu.Lock()
	state := server.clients["client1"]
	server.dedupMu.Unlock()

	if state.lastSeq != 1 {
		t.Fatalf("expected lastSeq 1, got %d", state.lastSeq)
	}
}

func TestApplyCommandDuplicateDELETE(t *testing.T) {
	server, store := newTestLeaderKVServer(t)

	if err := store.Put("name", "Ashwani"); err != nil {
		t.Fatal(err)
	}

	command := raft.Command{
		Type:     "DELETE",
		Key:      "name",
		ClientID: "client1",
		Seq:      1,
	}

	if err := server.ApplyCommand(command); err != nil {
		t.Fatalf("first DELETE failed: %v", err)
	}

	if err := server.ApplyCommand(command); err != nil {
		t.Fatalf("duplicate DELETE failed: %v", err)
	}

	_, err := store.Get("name")
	if err == nil {
		t.Fatal("expected key to be deleted")
	}
}

func TestApplyCommandRejectsSequenceConflict(t *testing.T) {
	server, store := newTestLeaderKVServer(t)

	first := raft.Command{
		Type:     "PUT",
		Key:      "name",
		Value:    "Ashwani",
		ClientID: "client1",
		Seq:      1,
	}

	if err := server.ApplyCommand(first); err != nil {
		t.Fatal(err)
	}

	conflict := first
	conflict.Value = "Different"

	err := server.ApplyCommand(conflict)
	if !errors.Is(err, ErrSequenceConflict) {
		t.Fatalf("expected ErrSequenceConflict, got %v", err)
	}

	value, err := store.Get("name")
	if err != nil {
		t.Fatal(err)
	}

	if value != "Ashwani" {
		t.Fatalf("conflicting request changed value to %s", value)
	}
}

func TestApplyCommandRejectsStaleSequence(t *testing.T) {
	server, _ := newTestLeaderKVServer(t)

	newer := raft.Command{
		Type:     "PUT",
		Key:      "name",
		Value:    "New",
		ClientID: "client1",
		Seq:      2,
	}

	if err := server.ApplyCommand(newer); err != nil {
		t.Fatal(err)
	}

	older := raft.Command{
		Type:     "PUT",
		Key:      "name",
		Value:    "Old",
		ClientID: "client1",
		Seq:      1,
	}

	err := server.ApplyCommand(older)
	if !errors.Is(err, ErrStaleRequest) {
		t.Fatalf("expected ErrStaleRequest, got %v", err)
	}
}

type countingStore struct {
	inner storage.Store

	mu       sync.Mutex
	putCalls int
}

func (s *countingStore) Put(key, value string) error {
	s.mu.Lock()
	s.putCalls++
	s.mu.Unlock()

	return s.inner.Put(key, value)
}

func (s *countingStore) Get(key string) (string, error) {
	return s.inner.Get(key)
}

func (s *countingStore) Delete(key string) error {
	return s.inner.Delete(key)
}

func (s *countingStore) Scan(startKey, endKey string) ([]storage.Entry, error) {
	return s.inner.Scan(startKey, endKey)
}

func TestDuplicateRequestThroughRaft(t *testing.T) {
	node := raft.NewNode("node1", nil)

	store := &countingStore{
		inner: storage.NewInMemoryStore(),
	}

	server, err := NewKVServer(node, store)
	if err != nil {
		t.Fatal(err)
	}

	if won := node.RunElection(); !won {
		t.Fatal("leader election failed")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	command := Command{
		Op:       OpPut,
		Key:      "name",
		Value:    "Ashwani",
		ClientID: "client1",
		Seq:      1,
	}

	// First request.
	if _, err := server.ProposeAndWait(ctx, command); err != nil {
		t.Fatalf("first request failed: %v", err)
	}

	// Retry the exact same request.
	if _, err := server.ProposeAndWait(ctx, command); err != nil {
		t.Fatalf("duplicate request failed: %v", err)
	}

	store.mu.Lock()
	calls := store.putCalls
	store.mu.Unlock()

	if calls != 1 {
		t.Fatalf("expected exactly 1 storage PUT, got %d", calls)
	}

	value, err := store.Get("name")
	if err != nil {
		t.Fatal(err)
	}

	if value != "Ashwani" {
		t.Fatalf("expected Ashwani, got %s", value)
	}
}
