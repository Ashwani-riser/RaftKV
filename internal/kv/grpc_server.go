package kv

import (
	"context"
	"errors"

	"github.com/Ashwani-riser/raftkv/api/raftpb"
)

// GRPCServer exposes KV operations over gRPC.
type GRPCServer struct {
	raftpb.UnimplementedKVServiceServer

	server *KVServer
}

// NewGRPCServer creates a client-facing KV gRPC server.
func NewGRPCServer(server *KVServer) (*GRPCServer, error) {
	if server == nil {
		return nil, errors.New("KV server cannot be nil")
	}

	return &GRPCServer{
		server: server,
	}, nil
}

// Put handles client PUT requests.
func (s *GRPCServer) Put(
	ctx context.Context,
	req *raftpb.PutRequest,
) (*raftpb.PutResponse, error) {
	if req == nil {
		return nil, errors.New("request cannot be nil")
	}

	command := Command{
		Op:       OpPut,
		Key:      req.GetKey(),
		Value:    req.GetValue(),
		ClientID: req.GetClientId(),
		Seq:      req.GetSeq(),
	}

	_, err := s.server.ProposeAndWait(ctx, command)
	if err != nil {
		var notLeader *NotLeaderError

		if errors.As(err, &notLeader) {
			return &raftpb.PutResponse{
				Error:    err.Error(),
				LeaderId: notLeader.LeaderID,
			}, nil
		}

		return &raftpb.PutResponse{
			Error: err.Error(),
		}, nil
	}

	return &raftpb.PutResponse{
		Success: true,
	}, nil
}

// Get handles client GET requests.
func (s *GRPCServer) Get(
	ctx context.Context,
	req *raftpb.GetRequest,
) (*raftpb.GetResponse, error) {
	if req == nil {
		return nil, errors.New("request cannot be nil")
	}

	value, err := s.server.Get(ctx, req.GetKey(), "", 0)
	if err != nil {
		var notLeader *NotLeaderError

		if errors.As(err, &notLeader) {
			return &raftpb.GetResponse{
				Error:    err.Error(),
				LeaderId: notLeader.LeaderID,
			}, nil
		}

		return &raftpb.GetResponse{
			Error: err.Error(),
		}, nil
	}

	return &raftpb.GetResponse{
		Value: value,
		Found: true,
	}, nil
}

// Delete handles client DELETE requests.
func (s *GRPCServer) Delete(
	ctx context.Context,
	req *raftpb.DeleteRequest,
) (*raftpb.DeleteResponse, error) {
	if req == nil {
		return nil, errors.New("request cannot be nil")
	}

	command := Command{
		Op:       OpDelete,
		Key:      req.GetKey(),
		ClientID: req.GetClientId(),
		Seq:      req.GetSeq(),
	}

	_, err := s.server.ProposeAndWait(ctx, command)
	if err != nil {
		var notLeader *NotLeaderError

		if errors.As(err, &notLeader) {
			return &raftpb.DeleteResponse{
				Error:    err.Error(),
				LeaderId: notLeader.LeaderID,
			}, nil
		}

		return &raftpb.DeleteResponse{
			Error: err.Error(),
		}, nil
	}

	return &raftpb.DeleteResponse{
		Success: true,
	}, nil
}
