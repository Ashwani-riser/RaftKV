package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/Ashwani-riser/raftkv/api/raftpb"
	"github.com/Ashwani-riser/raftkv/internal/kv"
	"github.com/Ashwani-riser/raftkv/internal/raft"
	"github.com/Ashwani-riser/raftkv/internal/storage"
	"google.golang.org/grpc"
)

func main() {
	mode := strings.ToLower(strings.TrimSpace(os.Getenv("RAFT_MODE")))

	var err error

	switch mode {
	case "", "standalone":
		err = runStandalone()

	case "node":
		err = runNode()

	default:
		err = fmt.Errorf("unknown RAFT_MODE %q", mode)
	}

	if err != nil {
		fmt.Fprintln(os.Stderr, "RaftKV error:", err)
		os.Exit(1)
	}
}

// runStandalone preserves the original single-node CLI.
func runStandalone() error {
	store, err := storage.OpenPersistentStore("data/raftkv.wal")
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer store.Close()

	scanner := bufio.NewScanner(os.Stdin)

	fmt.Println("Welcome to RaftKV!")
	fmt.Println("Type HELP to see available commands.")

	for {
		fmt.Print("RaftKV> ")

		if !scanner.Scan() {
			break
		}

		input := strings.TrimSpace(scanner.Text())
		if input == "" {
			continue
		}

		parts := strings.Fields(input)
		command := strings.ToUpper(parts[0])

		switch command {
		case "PUT":
			if len(parts) < 3 {
				fmt.Println("Usage: PUT <key> <value>")
				continue
			}

			key := parts[1]
			value := strings.Join(parts[2:], " ")

			if err := store.Put(key, value); err != nil {
				fmt.Println("ERROR:", err)
			} else {
				fmt.Println("OK")
			}

		case "GET":
			if len(parts) != 2 {
				fmt.Println("Usage: GET <key>")
				continue
			}

			value, err := store.Get(parts[1])
			if err != nil {
				fmt.Println("ERROR:", err)
			} else {
				fmt.Println(value)
			}

		case "DELETE":
			if len(parts) != 2 {
				fmt.Println("Usage: DELETE <key>")
				continue
			}

			if err := store.Delete(parts[1]); err != nil {
				fmt.Println("ERROR:", err)
			} else {
				fmt.Println("OK")
			}

		case "SCAN":
			if len(parts) != 3 {
				fmt.Println("Usage: SCAN <startKey|*> <endKey|*>")
				continue
			}

			startKey, endKey := parts[1], parts[2]

			if startKey == "*" {
				startKey = ""
			}
			if endKey == "*" {
				endKey = ""
			}

			entries, err := store.Scan(startKey, endKey)
			if err != nil {
				fmt.Println("ERROR:", err)
				continue
			}

			if len(entries) == 0 {
				fmt.Println("(no entries)")
				continue
			}

			for _, entry := range entries {
				fmt.Printf("%s %s\n", entry.Key, entry.Value)
			}

		case "HELP":
			fmt.Println("PUT <key> <value>")
			fmt.Println("GET <key>")
			fmt.Println("DELETE <key>")
			fmt.Println("SCAN <startKey|*> <endKey|*>")
			fmt.Println("HELP")
			fmt.Println("EXIT")

		case "EXIT":
			fmt.Println("Shutting down RaftKV...")
			return nil

		default:
			fmt.Println("Unknown command. Type HELP.")
		}
	}

	return scanner.Err()
}

// runNode starts one persistent Raft node.
func runNode() error {
	nodeID := strings.TrimSpace(os.Getenv("RAFT_NODE_ID"))
	listenAddr := strings.TrimSpace(os.Getenv("RAFT_LISTEN_ADDR"))
	dataDir := strings.TrimSpace(os.Getenv("RAFT_DATA_DIR"))

	if nodeID == "" || listenAddr == "" || dataDir == "" {
		return errors.New(
			"RAFT_NODE_ID, RAFT_LISTEN_ADDR and RAFT_DATA_DIR are required",
		)
	}

	peers, err := parsePeers(os.Getenv("RAFT_PEERS"), nodeID)
	if err != nil {
		return err
	}

	peerAddresses, err := parsePeerAddresses(
		os.Getenv("RAFT_PEER_ADDRESSES"),
		peers,
	)
	if err != nil {
		return err
	}

	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return fmt.Errorf("create data directory: %w", err)
	}

	// Create persistent Raft node.
	node, err := raft.NewNodeWithPersistence(
		nodeID,
		peers,
		filepath.Join(dataDir, "raft-state.json"),
	)
	if err != nil {
		return fmt.Errorf("create Raft node: %w", err)
	}

	// Open this node's independent application storage.
	store, err := storage.OpenPersistentStore(
		filepath.Join(dataDir, "raftkv.wal"),
	)
	if err != nil {
		return fmt.Errorf("open persistent store: %w", err)
	}
	defer store.Close()

	// Attach KV state machine before starting the node.
	kvServer, err := kv.NewKVServer(node, store)
	if err != nil {
		return fmt.Errorf("create KV server: %w", err)
	}

	// Start gRPC server and register both Raft and KV services.
	server, err := raft.StartGRPCServer(
		node,
		listenAddr,
		func(grpcServer *grpc.Server) error {
			adapter, err := kv.NewGRPCServer(kvServer)
			if err != nil {
				return fmt.Errorf("create KV gRPC adapter: %w", err)
			}

			raftpb.RegisterKVServiceServer(grpcServer, adapter)
			return nil
		},
	)
	if err != nil {
		return fmt.Errorf("start gRPC server: %w", err)
	}

	// Configure outgoing peer connections.
	transport, err := raft.NewGRPCTransport(peerAddresses)
	if err != nil {
		server.Close()
		return fmt.Errorf("create gRPC transport: %w", err)
	}

	node.SetTransport(transport)
	node.Start()

	fmt.Printf(
		"RaftKV node %s started on %s\n",
		nodeID,
		listenAddr,
	)
	fmt.Printf("Peers: %v\n", peers)
	fmt.Println("Services: RaftTransport, KVService")

	// Wait for shutdown signal.
	signalCtx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	<-signalCtx.Done()

	fmt.Printf("\nShutting down node %s...\n", nodeID)

	node.Stop()

	if err := server.Close(); err != nil {
		fmt.Println("gRPC shutdown warning:", err)
	}

	if err := transport.Close(); err != nil {
		fmt.Println("Transport shutdown warning:", err)
	}

	fmt.Println("Node stopped.")
	return nil
}

func parsePeers(raw, selfID string) ([]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}

	parts := strings.Split(raw, ",")
	peers := make([]string, 0, len(parts))
	seen := make(map[string]bool)

	for _, part := range parts {
		id := strings.TrimSpace(part)

		if id == "" || id == selfID || seen[id] {
			return nil, fmt.Errorf("invalid or duplicate peer ID %q", id)
		}

		seen[id] = true
		peers = append(peers, id)
	}

	return peers, nil
}

func parsePeerAddresses(
	raw string,
	peers []string,
) (map[string]string, error) {
	addresses := make(map[string]string)

	if len(peers) == 0 {
		if strings.TrimSpace(raw) != "" {
			return nil, errors.New(
				"RAFT_PEER_ADDRESSES must be empty when there are no peers",
			)
		}
		return addresses, nil
	}

	for _, item := range strings.Split(raw, ",") {
		parts := strings.SplitN(strings.TrimSpace(item), "=", 2)

		if len(parts) != 2 {
			return nil, fmt.Errorf("invalid peer address entry %q", item)
		}

		id := strings.TrimSpace(parts[0])
		address := strings.TrimSpace(parts[1])

		if id == "" || address == "" {
			return nil, fmt.Errorf("invalid peer address entry %q", item)
		}

		if _, exists := addresses[id]; exists {
			return nil, fmt.Errorf("duplicate peer address for %q", id)
		}

		addresses[id] = address
	}

	for _, peerID := range peers {
		if addresses[peerID] == "" {
			return nil, fmt.Errorf(
				"missing address for peer %q",
				peerID,
			)
		}
	}

	if len(addresses) != len(peers) {
		return nil, errors.New(
			"RAFT_PEER_ADDRESSES contains unknown peer IDs",
		)
	}

	return addresses, nil
}
