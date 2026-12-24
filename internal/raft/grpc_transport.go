package raft

import (
	"context"
	"errors"
	"time"

	"github.com/Ashwani-riser/raftkv/api/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const defaultGRPCTimeout = 500 * time.Millisecond

// GRPCTransport implements the Raft Transport interface using gRPC.
type GRPCTransport struct {
	connections map[string]*grpc.ClientConn
	clients     map[string]raftpb.RaftTransportClient
	timeout     time.Duration
}

// NewGRPCTransport creates connections to remote Raft nodes.
//
// addresses maps node IDs to their gRPC addresses.
// Example: node2 -> localhost:9002
func NewGRPCTransport(addresses map[string]string) (*GRPCTransport, error) {
	if len(addresses) == 0 {
		return nil, errors.New("at least one peer address is required")
	}

	transport := &GRPCTransport{
		connections: make(map[string]*grpc.ClientConn, len(addresses)),
		clients:     make(map[string]raftpb.RaftTransportClient, len(addresses)),
		timeout:     defaultGRPCTimeout,
	}

	for nodeID, address := range addresses {
		if nodeID == "" || address == "" {
			transport.Close()
			return nil, errors.New("node ID and address cannot be empty")
		}

		if _, exists := transport.clients[nodeID]; exists {
			transport.Close()
			return nil, errors.New("duplicate node ID")
		}

		conn, err := grpc.NewClient(
			address,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			transport.Close()
			return nil, err
		}

		transport.connections[nodeID] = conn
		transport.clients[nodeID] = raftpb.NewRaftTransportClient(conn)
	}

	return transport, nil
}

// RequestVote sends a vote request to a remote node.
func (t *GRPCTransport) RequestVote(
	targetID string,
	args RequestVoteArgs,
) (RequestVoteReply, error) {
	client, exists := t.clients[targetID]
	if !exists {
		return RequestVoteReply{}, errors.New("unknown peer: " + targetID)
	}

	ctx, cancel := context.WithTimeout(context.Background(), t.timeout)
	defer cancel()

	reply, err := client.RequestVote(ctx, &raftpb.RequestVoteRequest{
		Term:         args.Term,
		CandidateId:  args.CandidateID,
		LastLogIndex: args.LastLogIndex,
		LastLogTerm:  args.LastLogTerm,
	})
	if err != nil {
		return RequestVoteReply{}, err
	}

	return RequestVoteReply{
		Term:        reply.GetTerm(),
		VoteGranted: reply.GetVoteGranted(),
	}, nil
}

// AppendEntries sends log entries or a heartbeat to a remote node.
func (t *GRPCTransport) AppendEntries(
	targetID string,
	args AppendEntriesArgs,
) (AppendEntriesReply, error) {
	client, exists := t.clients[targetID]
	if !exists {
		return AppendEntriesReply{}, errors.New("unknown peer: " + targetID)
	}

	entries := make([]*raftpb.LogEntry, 0, len(args.Entries))

	for _, entry := range args.Entries {
		entries = append(entries, &raftpb.LogEntry{
			Index:   entry.Index,
			Term:    entry.Term,
			Command: append([]byte(nil), entry.Command...),
		})
	}

	ctx, cancel := context.WithTimeout(context.Background(), t.timeout)
	defer cancel()

	reply, err := client.AppendEntries(ctx, &raftpb.AppendEntriesRequest{
		Term:         args.Term,
		LeaderId:     args.LeaderID,
		PrevLogIndex: args.PrevLogIndex,
		PrevLogTerm:  args.PrevLogTerm,
		Entries:      entries,
		LeaderCommit: args.LeaderCommit,
	})
	if err != nil {
		return AppendEntriesReply{}, err
	}

	return AppendEntriesReply{
		Term:    reply.GetTerm(),
		Success: reply.GetSuccess(),
	}, nil
}

// Close releases all gRPC connections.
func (t *GRPCTransport) Close() error {
	var firstErr error

	for nodeID, conn := range t.connections {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}

		delete(t.connections, nodeID)
		delete(t.clients, nodeID)
	}

	return firstErr
}

// SetTimeout changes the timeout used for outgoing RPC calls.
func (t *GRPCTransport) SetTimeout(timeout time.Duration) error {
	if timeout <= 0 {
		return errors.New("timeout must be greater than zero")
	}

	t.timeout = timeout
	return nil
}

// Compile-time verification.
var _ Transport = (*GRPCTransport)(nil)
