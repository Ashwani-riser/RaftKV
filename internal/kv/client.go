package kv

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Ashwani-riser/raftkv/internal/raft"
)

var (
	ErrNoServers      = errors.New("client has no servers")
	ErrRetryExhausted = errors.New("client retry limit exhausted")
)

const (
	defaultMaxAttempts = 9
	retryDelay         = 25 * time.Millisecond
)

// Client sends operations to the Raft KV cluster.
type Client struct {
	servers     map[string]*KVServer
	serverOrder []string

	clientID string
	leaderID string
	seq      uint64

	maxAttempts int

	// Serializes operations from the same client.
	mu sync.Mutex
}

// NewClient creates a client with an automatically generated ID.
func NewClient(servers ...*KVServer) (*Client, error) {
	if len(servers) == 0 {
		return nil, ErrNoServers
	}

	clientID, err := generateClientID()
	if err != nil {
		return nil, fmt.Errorf("generate client ID: %w", err)
	}

	serverMap := make(map[string]*KVServer, len(servers))
	serverOrder := make([]string, 0, len(servers))

	for _, server := range servers {
		if server == nil {
			return nil, errors.New("server cannot be nil")
		}

		id := server.node.GetID()

		if id == "" {
			return nil, errors.New("server has an empty node ID")
		}

		if _, exists := serverMap[id]; exists {
			return nil, fmt.Errorf("duplicate server ID %q", id)
		}

		serverMap[id] = server
		serverOrder = append(serverOrder, id)
	}

	return &Client{
		servers:     serverMap,
		serverOrder: serverOrder,
		clientID:    clientID,
		maxAttempts: defaultMaxAttempts,
	}, nil
}

// generateClientID generates a random client identifier.
func generateClientID() (string, error) {
	var id [16]byte

	if _, err := rand.Read(id[:]); err != nil {
		return "", err
	}

	return hex.EncodeToString(id[:]), nil
}

// Put writes a key-value pair through the Raft cluster.
func (c *Client) Put(
	ctx context.Context,
	key string,
	value string,
) error {
	return c.execute(ctx, OpPut, key, value)
}

// Delete removes a key through the Raft cluster.
func (c *Client) Delete(
	ctx context.Context,
	key string,
) error {
	return c.execute(ctx, OpDelete, key, "")
}

// Get reads a value using Raft ReadIndex.
func (c *Client) Get(
	ctx context.Context,
	key string,
) (string, error) {
	if ctx == nil {
		return "", errors.New("context cannot be nil")
	}

	if err := ctx.Err(); err != nil {
		return "", err
	}

	if key == "" {
		return "", errors.New("key cannot be empty")
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	var lastErr error

	for attempt := 0; attempt < c.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return "", err
		}

		servers := c.orderedServers()

		for _, server := range servers {
			if err := ctx.Err(); err != nil {
				return "", err
			}

			value, err := server.Get(
				ctx,
				key,
				c.clientID,
				0,
			)

			if err == nil {
				return value, nil
			}

			lastErr = err

			var notLeaderErr *NotLeaderError
			if errors.As(err, &notLeaderErr) {
				if notLeaderErr.LeaderID != "" {
					c.leaderID = notLeaderErr.LeaderID
				}
				continue
			}

			if ctx.Err() != nil {
				return "", ctx.Err()
			}

			// Retry errors that may be resolved by contacting
			// another node or obtaining a fresh quorum.
			if errors.Is(err, raft.ErrNoQuorum) ||
				errors.Is(err, raft.ErrTransportUnavailable) ||
				errors.Is(err, raft.ErrNoCommittedEntry) {
				continue
			}

			// For example, key not found is a completed read,
			// not a reason to retry another server.
			return "", err
		}

		if attempt+1 < c.maxAttempts {
			timer := time.NewTimer(retryDelay)

			select {
			case <-ctx.Done():
				timer.Stop()
				return "", ctx.Err()

			case <-timer.C:
			}
		}
	}

	if lastErr != nil {
		return "", fmt.Errorf("%w: last error: %v",
			ErrRetryExhausted, lastErr)
	}

	return "", ErrRetryExhausted
}

// execute sends one logical write operation with the same sequence
// number across all retries.
func (c *Client) execute(
	ctx context.Context,
	op Op,
	key string,
	value string,
) error {
	if ctx == nil {
		return errors.New("context cannot be nil")
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	// Allocate sequence only once per logical operation.
	c.seq++

	command := Command{
		Op:       op,
		Key:      key,
		Value:    value,
		ClientID: c.clientID,
		Seq:      c.seq,
	}

	var lastErr error

	for attempt := 0; attempt < c.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		servers := c.orderedServers()

		for _, server := range servers {
			if err := ctx.Err(); err != nil {
				return err
			}

			_, err := server.ProposeAndWait(ctx, command)
			if err == nil {
				return nil
			}

			lastErr = err

			var notLeaderErr *NotLeaderError
			if errors.As(err, &notLeaderErr) {
				if notLeaderErr.LeaderID != "" {
					c.leaderID = notLeaderErr.LeaderID
				}
			}

			if ctx.Err() != nil {
				return ctx.Err()
			}
		}

		if attempt+1 < c.maxAttempts {
			timer := time.NewTimer(retryDelay)

			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()

			case <-timer.C:
			}
		}
	}

	if lastErr != nil {
		return fmt.Errorf("%w: last error: %v",
			ErrRetryExhausted, lastErr)
	}

	return ErrRetryExhausted
}

// orderedServers puts the known leader first.
// Remaining servers retain constructor order.
func (c *Client) orderedServers() []*KVServer {
	ordered := make([]*KVServer, 0, len(c.serverOrder))

	if leader, exists := c.servers[c.leaderID]; exists {
		ordered = append(ordered, leader)
	}

	for _, id := range c.serverOrder {
		if id != c.leaderID {
			ordered = append(ordered, c.servers[id])
		}
	}

	return ordered
}
