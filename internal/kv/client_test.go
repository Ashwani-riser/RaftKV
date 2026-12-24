package kv

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Ashwani-riser/raftkv/internal/raft"
	"github.com/Ashwani-riser/raftkv/internal/storage"
)

func TestNewClientRejectsNoServers(t *testing.T) {
	_, err := NewClient()

	if !errors.Is(err, ErrNoServers) {
		t.Fatalf("expected ErrNoServers, got %v", err)
	}
}

func TestNewClientRejectsNilServer(t *testing.T) {
	_, err := NewClient(nil)

	if err == nil {
		t.Fatal("expected error for nil server")
	}
}

func TestClientRedirectsToLeader(t *testing.T) {
	// Create node1 and elect it as a single-node leader.
	leaderNode := raft.NewNode("node1", nil)
	leaderStore := storage.NewInMemoryStore()

	leaderServer, err := NewKVServer(leaderNode, leaderStore)
	if err != nil {
		t.Fatalf("create leader server: %v", err)
	}

	if won := leaderNode.RunElection(); !won {
		t.Fatal("node1 election failed")
	}

	// Create node2 as a follower.
	followerNode := raft.NewNode("node2", nil)
	followerStore := storage.NewInMemoryStore()

	followerServer, err := NewKVServer(followerNode, followerStore)
	if err != nil {
		t.Fatalf("create follower server: %v", err)
	}

	// Teach node2 that node1 is the leader.
	reply := followerNode.AppendEntries(raft.AppendEntriesArgs{
		Term:         1,
		LeaderID:     "node1",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
	})

	if !reply.Success {
		t.Fatal("failed to teach follower about leader")
	}

	// Follower comes first intentionally.
	client, err := NewClient(followerServer, leaderServer)
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		2*time.Second,
	)
	defer cancel()

	// Client should receive NotLeader from node2,
	// discover node1, and successfully write there.
	if err := client.Put(ctx, "name", "Ashwani"); err != nil {
		t.Fatalf("client PUT failed: %v", err)
	}

	value, err := leaderStore.Get("name")
	if err != nil {
		t.Fatalf("leader store GET failed: %v", err)
	}

	if value != "Ashwani" {
		t.Fatalf("expected Ashwani, got %q", value)
	}

	// Verify the client remembered the discovered leader.
	if client.leaderID != "node1" {
		t.Fatalf("expected remembered leader node1, got %q", client.leaderID)
	}

	// Verify sequence was allocated only once.
	if client.seq != 1 {
		t.Fatalf("expected sequence 1, got %d", client.seq)
	}

	// Stop both nodes.
	leaderNode.Stop()
	followerNode.Stop()
}
