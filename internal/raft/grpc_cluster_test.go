package raft

import (
	"testing"
	"time"
)

func TestThreeNodeGRPCClusterLeaderElection(t *testing.T) {
	// Create three Raft nodes.
	node1 := NewNode("node-1", []string{"node-2", "node-3"})
	node2 := NewNode("node-2", []string{"node-1", "node-3"})
	node3 := NewNode("node-3", []string{"node-1", "node-2"})

	nodes := map[string]*Node{
		"node-1": node1,
		"node-2": node2,
		"node-3": node3,
	}

	// Start gRPC servers first.
	servers := make(map[string]*GRPCServerHandle)

	for id, node := range nodes {
		server, err := StartGRPCServer(node, "127.0.0.1:0")
		if err != nil {
			t.Fatalf("failed to start server for %s: %v", id, err)
		}

		servers[id] = server
	}

	defer func() {
		for _, node := range nodes {
			node.Stop()
		}

		for _, server := range servers {
			_ = server.Close()
		}
	}()

	// Configure each node's gRPC transport.
	transports := make(map[string]*GRPCTransport)

	for id := range nodes {
		addresses := make(map[string]string)

		for peerID, server := range servers {
			if peerID != id {
				addresses[peerID] = server.Addr().String()
			}
		}

		transport, err := NewGRPCTransport(addresses)
		if err != nil {
			t.Fatalf("failed to create transport for %s: %v", id, err)
		}

		if err := transport.SetTimeout(2 * time.Second); err != nil {
			t.Fatalf("failed to set timeout for %s: %v", id, err)
		}

		transports[id] = transport
		nodes[id].SetTransport(transport)
	}

	defer func() {
		for _, transport := range transports {
			_ = transport.Close()
		}
	}()

	// Start all nodes.
	for _, node := range nodes {
		node.Start()
	}

	// Run election on node-1.
	if !node1.RunElection() {
		t.Fatal("node-1 failed to win the election")
	}

	// Verify exactly one leader exists.
	leaderCount := 0

	for id, node := range nodes {
		if node.GetState() == Leader {
			leaderCount++
			if id != "node-1" {
				t.Fatalf("unexpected leader: %s", id)
			}
		}
	}

	if leaderCount != 1 {
		t.Fatalf("expected exactly one leader, got %d", leaderCount)
	}
}
