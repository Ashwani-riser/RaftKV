package kv

import (
	"context"
	"errors"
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
func TestProposeAndWaitRejectsGet(t *testing.T) {
	server, _ := newTestLeaderKVServer(t)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	command := Command{
		Op:       OpGet,
		Key:      "name",
		ClientID: "client1",
		Seq:      1,
	}

	_, err := server.ProposeAndWait(ctx, command)

	if err != ErrUnsupportedRead {
		t.Fatalf("expected ErrUnsupportedRead, got %v", err)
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
