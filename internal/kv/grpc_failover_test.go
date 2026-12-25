package kv

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/Ashwani-riser/raftkv/api/raftpb"
	"github.com/Ashwani-riser/raftkv/internal/raft"
	"github.com/Ashwani-riser/raftkv/internal/storage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	failoverTrials  = 5
	failoverTimeout = 8 * time.Second
)

func TestThreeNodeGRPCFailoverRecovery(t *testing.T) {
	var electionTimes []time.Duration
	var recoveryTimes []time.Duration

	for trial := 1; trial <= failoverTrials; trial++ {
		electionTime, recoveryTime, err := runFailoverTrial(t, trial)
		if err != nil {
			t.Fatalf("trial %d failed: %v", trial, err)
		}

		electionTimes = append(electionTimes, electionTime)
		recoveryTimes = append(recoveryTimes, recoveryTime)

		t.Logf("Trial %d: election = %v, recovery = %v",
			trial, electionTime, recoveryTime)
	}

	logDurationStats(t, "ELECTION TIME", electionTimes)
	logDurationStats(t, "END-TO-END RECOVERY TIME", recoveryTimes)
}

func logDurationStats(t *testing.T, name string, values []time.Duration) {
	if len(values) == 0 {
		t.Fatalf("no measurements available for %s", name)
	}

	sorted := append([]time.Duration(nil), values...)

	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i] < sorted[j]
	})

	t.Logf("========== %s ==========", name)
	t.Logf("Trials:  %d", len(sorted))
	t.Logf("Minimum: %v", sorted[0])
	t.Logf("Median:  %v", sorted[len(sorted)/2])
	t.Logf("Maximum: %v", sorted[len(sorted)-1])
}

func runFailoverTrial(t *testing.T, trial int) (time.Duration, time.Duration, error) {
	node1 := raft.NewNode("node-1", []string{"node-2", "node-3"})
	node2 := raft.NewNode("node-2", []string{"node-1", "node-3"})
	node3 := raft.NewNode("node-3", []string{"node-1", "node-2"})

	nodes := map[string]*raft.Node{
		"node-1": node1,
		"node-2": node2,
		"node-3": node3,
	}

	kvServers := make(map[string]*KVServer)
	servers := make(map[string]*raft.GRPCServerHandle)
	transports := make(map[string]*raft.GRPCTransport)

	cleanup := func() {
		for _, node := range nodes {
			node.Stop()
		}

		for _, transport := range transports {
			_ = transport.Close()
		}

		for _, server := range servers {
			if server != nil {
				_ = server.Close()
			}
		}
	}

	for id, node := range nodes {
		store := storage.NewInMemoryStore()

		server, err := NewKVServer(node, store)
		if err != nil {
			cleanup()
			return 0, 0, fmt.Errorf("create KV server %s: %w", id, err)
		}

		kvServers[id] = server
	}

	for id, node := range nodes {
		kvGRPC, err := NewGRPCServer(kvServers[id])
		if err != nil {
			cleanup()
			return 0, 0, fmt.Errorf("create gRPC adapter %s: %w", id, err)
		}

		server, err := raft.StartGRPCServer(
			node,
			"127.0.0.1:0",
			func(gs *grpc.Server) error {
				raftpb.RegisterKVServiceServer(gs, kvGRPC)
				return nil
			},
		)
		if err != nil {
			cleanup()
			return 0, 0, fmt.Errorf("start gRPC server %s: %w", id, err)
		}

		servers[id] = server
	}

	for id, node := range nodes {
		addresses := make(map[string]string)

		for peerID, server := range servers {
			if peerID != id {
				addresses[peerID] = server.Addr().String()
			}
		}

		transport, err := raft.NewGRPCTransport(addresses)
		if err != nil {
			cleanup()
			return 0, 0, fmt.Errorf("create transport %s: %w", id, err)
		}

		if err := transport.SetTimeout(500 * time.Millisecond); err != nil {
			cleanup()
			return 0, 0, fmt.Errorf("set transport timeout %s: %w", id, err)
		}

		transports[id] = transport
		node.SetTransport(transport)
	}

	for _, node := range nodes {
		node.Start()
	}

	if !node1.RunElection() {
		cleanup()
		return 0, 0, fmt.Errorf("node-1 failed to become initial leader")
	}

	// Warm-up write ensures the initial leader has a committed current-term entry.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)

	_, err := kvServers["node-1"].ProposeAndWait(ctx, Command{
		Op:       OpPut,
		Key:      fmt.Sprintf("warmup-%d", trial),
		Value:    "ready",
		ClientID: fmt.Sprintf("warmup-client-%d", trial),
		Seq:      1,
	})

	cancel()

	if err != nil {
		cleanup()
		return 0, 0, fmt.Errorf("warm-up write failed: %w", err)
	}

	// Simulate old leader failure.
	start := time.Now()

	node1.Stop()

	if err := servers["node-1"].Close(); err != nil {
		cleanup()
		return 0, 0, fmt.Errorf("stop old leader server: %w", err)
	}

	servers["node-1"] = nil

	// Measure time until one surviving node becomes leader.
	electionDeadline := time.Now().Add(failoverTimeout)
	var electionTime time.Duration

	for time.Now().Before(electionDeadline) {
		if node2.GetState() == raft.Leader ||
			node3.GetState() == raft.Leader {

			electionTime = time.Since(start)
			break
		}

		time.Sleep(5 * time.Millisecond)
	}

	if electionTime == 0 {
		cleanup()
		return 0, 0, fmt.Errorf("new leader election timed out")
	}

	t.Logf("Trial %d: election time = %v", trial, electionTime)

	// Connect to surviving KV services.
	clients := make(map[string]raftpb.KVServiceClient)
	connections := make([]*grpc.ClientConn, 0, 2)

	for _, id := range []string{"node-2", "node-3"} {
		conn, err := grpc.Dial(
			servers[id].Addr().String(),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			for _, c := range connections {
				_ = c.Close()
			}

			cleanup()
			return 0, 0, fmt.Errorf("dial %s: %w", id, err)
		}

		connections = append(connections, conn)
		clients[id] = raftpb.NewKVServiceClient(conn)
	}

	defer func() {
		for _, conn := range connections {
			_ = conn.Close()
		}

		cleanup()
	}()

	ctx, cancel = context.WithTimeout(context.Background(), failoverTimeout)
	defer cancel()

	request := &raftpb.PutRequest{
		Key:      fmt.Sprintf("recovery-%d", trial),
		Value:    "recovered",
		ClientId: fmt.Sprintf("recovery-client-%d", trial),
		Seq:      1,
	}

	// Retry until the first successful client write.
	for {
		if ctx.Err() != nil {
			return 0, 0, fmt.Errorf(
				"recovery timed out after %v", failoverTimeout,
			)
		}

		for _, id := range []string{"node-2", "node-3"} {
			callCtx, callCancel := context.WithTimeout(ctx, 500*time.Millisecond)

			response, callErr := clients[id].Put(callCtx, request)

			callCancel()

			if callErr == nil && response.GetSuccess() {
				return electionTime, time.Since(start), nil
			}
		}

		time.Sleep(10 * time.Millisecond)
	}
}
