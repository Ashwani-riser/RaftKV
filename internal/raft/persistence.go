package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

var ErrNoPersistentState = errors.New("raft persistent state not found")

// PersistentState contains the state that must survive a server restart.
type PersistentState struct {
	CurrentTerm uint64     `json:"currentTerm"`
	VotedFor    string     `json:"votedFor"`
	Log         []LogEntry `json:"log"`
}

// FilePersister stores Raft state on disk.
type FilePersister struct {
	mu   sync.Mutex
	path string
}

func NewFilePersister(path string) (*FilePersister, error) {
	if path == "" {
		return nil, errors.New("persistence path cannot be empty")
	}

	dir := filepath.Dir(path)

	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("create persistence directory: %w", err)
	}

	return &FilePersister{
		path: path,
	}, nil
}

// Save atomically writes the complete Raft persistent state.
func (p *FilePersister) Save(state PersistentState) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if err := validatePersistentState(state); err != nil {
		return err
	}

	data, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("encode persistent state: %w", err)
	}

	dir := filepath.Dir(p.path)

	tempFile, err := os.CreateTemp(dir, ".raft-state-*")
	if err != nil {
		return fmt.Errorf("create temporary state file: %w", err)
	}

	tempPath := tempFile.Name()
	defer os.Remove(tempPath)

	if _, err := tempFile.Write(data); err != nil {
		tempFile.Close()
		return fmt.Errorf("write persistent state: %w", err)
	}

	if err := tempFile.Sync(); err != nil {
		tempFile.Close()
		return fmt.Errorf("sync persistent state: %w", err)
	}

	if err := tempFile.Close(); err != nil {
		return fmt.Errorf("close temporary state file: %w", err)
	}

	if err := os.Rename(tempPath, p.path); err != nil {
		return fmt.Errorf("replace persistent state: %w", err)
	}

	// Sync the directory so the rename is durable where supported.
	dirFile, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("open persistence directory: %w", err)
	}
	defer dirFile.Close()

	if err := dirFile.Sync(); err != nil {
		return fmt.Errorf("sync persistence directory: %w", err)
	}

	return nil
}

// Load reads the previously saved Raft state.
func (p *FilePersister) Load() (PersistentState, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	data, err := os.ReadFile(p.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return PersistentState{}, ErrNoPersistentState
		}
		return PersistentState{}, fmt.Errorf("read persistent state: %w", err)
	}

	var state PersistentState

	if err := json.Unmarshal(data, &state); err != nil {
		return PersistentState{}, fmt.Errorf("decode persistent state: %w", err)
	}

	if err := validatePersistentState(state); err != nil {
		return PersistentState{}, err
	}

	// Return an independent copy of the log commands.
	copiedLog := make([]LogEntry, len(state.Log))
	for i, entry := range state.Log {
		copiedLog[i] = entry
		copiedLog[i].Command = append([]byte(nil), entry.Command...)
	}
	state.Log = copiedLog

	return state, nil
}

func validatePersistentState(state PersistentState) error {
	for i, entry := range state.Log {
		expectedIndex := uint64(i + 1)

		if entry.Index != expectedIndex {
			return fmt.Errorf(
				"invalid log index at position %d: expected %d, got %d",
				i,
				expectedIndex,
				entry.Index,
			)
		}

		if entry.Term == 0 || entry.Term > state.CurrentTerm {
			return fmt.Errorf(
				"invalid term %d at log index %d",
				entry.Term,
				entry.Index,
			)
		}
	}

	return nil
}
