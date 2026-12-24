package raft

import (
	"context"
	"errors"

	"github.com/Ashwani-riser/raftkv/api/raftpb"
)

// GRPCServer exposes an existing Raft Node over gRPC.
type GRPCServer struct {
	raftpb.UnimplementedRaftTransportServer

	node *Node
}

// NewGRPCServer creates a gRPC adapter for a Raft node.
func NewGRPCServer(node *Node) (*GRPCServer, error) {
	if node == nil {
		return nil, errors.New("raft node cannot be nil")
	}

	return &GRPCServer{
		node: node,
	}, nil
}

// RequestVote forwards an incoming vote request to the Raft node.
func (s *GRPCServer) RequestVote(
	_ context.Context,
	req *raftpb.RequestVoteRequest,
) (*raftpb.RequestVoteResponse, error) {
	if req == nil {
		return nil, errors.New("request cannot be nil")
	}

	reply := s.node.RequestVote(RequestVoteArgs{
		Term:         req.GetTerm(),
		CandidateID:  req.GetCandidateId(),
		LastLogIndex: req.GetLastLogIndex(),
		LastLogTerm:  req.GetLastLogTerm(),
	})

	return &raftpb.RequestVoteResponse{
		Term:        reply.Term,
		VoteGranted: reply.VoteGranted,
	}, nil
}

// AppendEntries forwards an incoming replication request to the Raft node.
func (s *GRPCServer) AppendEntries(
	_ context.Context,
	req *raftpb.AppendEntriesRequest,
) (*raftpb.AppendEntriesResponse, error) {
	if req == nil {
		return nil, errors.New("request cannot be nil")
	}

	entries := make([]LogEntry, 0, len(req.GetEntries()))

	for _, entry := range req.GetEntries() {
		if entry == nil {
			return nil, errors.New("log entry cannot be nil")
		}

		entries = append(entries, LogEntry{
			Index:   entry.GetIndex(),
			Term:    entry.GetTerm(),
			Command: append([]byte(nil), entry.GetCommand()...),
		})
	}

	reply := s.node.AppendEntries(AppendEntriesArgs{
		Term:         req.GetTerm(),
		LeaderID:     req.GetLeaderId(),
		PrevLogIndex: req.GetPrevLogIndex(),
		PrevLogTerm:  req.GetPrevLogTerm(),
		Entries:      entries,
		LeaderCommit: req.GetLeaderCommit(),
	})

	return &raftpb.AppendEntriesResponse{
		Term:    reply.Term,
		Success: reply.Success,
	}, nil
}
