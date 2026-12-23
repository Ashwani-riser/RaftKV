package kv

import (
	"encoding/json"
	"errors"
)

type Op string

const (
	OpPut    Op = "PUT"
	OpDelete Op = "DELETE"
	OpGet    Op = "GET"
)

// Command represents a client operation submitted through Raft.
type Command struct {
	Op       Op     `json:"type"`
	Key      string `json:"key"`
	Value    string `json:"value,omitempty"`
	ClientID string `json:"client_id"`
	Seq      uint64 `json:"seq"`
}

// EncodeCommand converts a Command into bytes for the Raft log.
func EncodeCommand(command Command) ([]byte, error) {
	if command.Op != OpPut &&
		command.Op != OpDelete &&
		command.Op != OpGet {
		return nil, errors.New("unsupported operation")
	}

	if command.Key == "" {
		return nil, errors.New("key cannot be empty")
	}

	if command.ClientID == "" {
		return nil, errors.New("client ID cannot be empty")
	}

	if command.Seq == 0 {
		return nil, errors.New("sequence number must be greater than zero")
	}

	data, err := json.Marshal(command)
	if err != nil {
		return nil, err
	}

	return data, nil
}

// DecodeCommand converts Raft log bytes back into a Command.
func DecodeCommand(data []byte) (Command, error) {
	var command Command

	if err := json.Unmarshal(data, &command); err != nil {
		return Command{}, err
	}

	if command.Op != OpPut &&
		command.Op != OpDelete &&
		command.Op != OpGet {
		return Command{}, errors.New("unsupported operation")
	}

	if command.Key == "" {
		return Command{}, errors.New("key cannot be empty")
	}

	if command.ClientID == "" {
		return Command{}, errors.New("client ID cannot be empty")
	}

	if command.Seq == 0 {
		return Command{}, errors.New("sequence number must be greater than zero")
	}

	return command, nil
}
