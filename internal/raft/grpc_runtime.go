package raft

import (
	"errors"
	"net"
	"sync"

	"github.com/Ashwani-riser/raftkv/api/raftpb"
	"google.golang.org/grpc"
)

// GRPCServerHandle manages the lifecycle of a running gRPC server.
type GRPCServerHandle struct {
	server   *grpc.Server
	listener net.Listener

	done chan struct{}

	mu       sync.Mutex
	serveErr error
}

// StartGRPCServer starts a gRPC server on the given TCP address.
//
// Optional register callbacks allow other packages to register
// additional services without creating import cycles.
//
// Example address: ":9001"
func StartGRPCServer(
	node *Node,
	address string,
	register ...func(*grpc.Server) error,
) (*GRPCServerHandle, error) {
	if node == nil {
		return nil, errors.New("raft node cannot be nil")
	}

	if address == "" {
		return nil, errors.New("server address cannot be empty")
	}

	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}

	adapter, err := NewGRPCServer(node)
	if err != nil {
		_ = listener.Close()
		return nil, err
	}

	server := grpc.NewServer()

	raftpb.RegisterRaftTransportServer(server, adapter)

	// Register optional additional services before Serve starts.
	for _, callback := range register {
		if callback == nil {
			continue
		}

		if err := callback(server); err != nil {
			server.Stop()
			_ = listener.Close()
			return nil, err
		}
	}

	handle := &GRPCServerHandle{
		server:   server,
		listener: listener,
		done:     make(chan struct{}),
	}

	go func() {
		err := server.Serve(listener)

		handle.mu.Lock()
		handle.serveErr = err
		handle.mu.Unlock()

		close(handle.done)
	}()

	return handle, nil
}

// Addr returns the actual listener address.
// Useful when the server starts on port 0.
func (h *GRPCServerHandle) Addr() net.Addr {
	return h.listener.Addr()
}

// Close gracefully stops the gRPC server.
func (h *GRPCServerHandle) Close() error {
	h.server.GracefulStop()

	<-h.done

	h.mu.Lock()
	defer h.mu.Unlock()

	return h.serveErr
}
