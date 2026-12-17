package storage

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

type SSTable struct {
	path string
}

func WriteSSTable(dir string, id uint64, entries []Entry) (*SSTable, error) {
	if dir == "" {
		return nil, errors.New("SSTable directory cannot be empty")
	}

	if len(entries) == 0 {
		return nil, errors.New("cannot write empty SSTable")
	}

	// Ensure entries are sorted and keys are unique.
	for i := 1; i < len(entries); i++ {
		if entries[i-1].Key >= entries[i].Key {
			return nil, errors.New("SSTable entries must have unique sorted keys")
		}
	}

	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("create SSTable directory: %w", err)
	}

	finalPath := filepath.Join(
		dir,
		fmt.Sprintf("%06d.sst", id),
	)

	// Never overwrite an existing SSTable.
	if _, err := os.Stat(finalPath); err == nil {
		return nil, fmt.Errorf("SSTable already exists: %s", finalPath)
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("check SSTable path: %w", err)
	}

	tempFile, err := os.CreateTemp(dir, "*.tmp")
	if err != nil {
		return nil, fmt.Errorf("create temporary SSTable: %w", err)
	}

	tempPath := tempFile.Name()
	published := false

	defer func() {
		if !published {
			os.Remove(tempPath)
		}
	}()

	writer := bufio.NewWriter(tempFile)
	encoder := json.NewEncoder(writer)

	for _, entry := range entries {
		record := struct {
			Key   string `json:"key"`
			Value string `json:"value"`
		}{
			Key:   entry.Key,
			Value: entry.Value,
		}

		if err := encoder.Encode(record); err != nil {
			tempFile.Close()
			return nil, fmt.Errorf("encode SSTable entry: %w", err)
		}
	}

	if err := writer.Flush(); err != nil {
		tempFile.Close()
		return nil, fmt.Errorf("flush SSTable buffer: %w", err)
	}

	if err := tempFile.Sync(); err != nil {
		tempFile.Close()
		return nil, fmt.Errorf("sync SSTable: %w", err)
	}

	if err := tempFile.Close(); err != nil {
		return nil, fmt.Errorf("close SSTable: %w", err)
	}

	// Publish the complete file atomically.
	if err := os.Link(tempPath, finalPath); err != nil {
		return nil, fmt.Errorf("publish SSTable: %w", err)
	}

	if err := os.Remove(tempPath); err != nil {
		os.Remove(finalPath)
		return nil, fmt.Errorf("remove temporary SSTable: %w", err)
	}

	published = true

	// Sync the directory so the published filename is durable.
	dirFile, err := os.Open(dir)
	if err != nil {
		os.Remove(finalPath)
		return nil, fmt.Errorf("open SSTable directory: %w", err)
	}

	if err := dirFile.Sync(); err != nil {
		dirFile.Close()
		os.Remove(finalPath)
		return nil, fmt.Errorf("sync SSTable directory: %w", err)
	}

	if err := dirFile.Close(); err != nil {
		os.Remove(finalPath)
		return nil, fmt.Errorf("close SSTable directory: %w", err)
	}

	return &SSTable{path: finalPath}, nil
}

// ReadAll reads all entries from an SSTable.
func (s *SSTable) ReadAll() ([]Entry, error) {
	if s == nil || s.path == "" {
		return nil, errors.New("invalid SSTable")
	}

	file, err := os.Open(s.path)
	if err != nil {
		return nil, fmt.Errorf("open SSTable: %w", err)
	}
	defer file.Close()

	reader := bufio.NewReader(file)
	var entries []Entry

	for {
		line, err := reader.ReadBytes('\n')

		if err == io.EOF {
			if len(line) > 0 {
				return nil, errors.New("incomplete SSTable record")
			}
			break
		}

		if err != nil {
			return nil, fmt.Errorf("read SSTable: %w", err)
		}

		var entry Entry

		if err := json.Unmarshal(line, &entry); err != nil {
			return nil, fmt.Errorf("decode SSTable entry: %w", err)
		}

		if entry.Key == "" {
			return nil, errors.New("SSTable contains empty key")
		}

		if len(entries) > 0 && entries[len(entries)-1].Key >= entry.Key {
			return nil, errors.New("SSTable entries are not sorted")
		}

		entries = append(entries, entry)
	}

	return entries, nil
}
