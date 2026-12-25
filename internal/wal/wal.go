package wal

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const (
	OpPut    = "PUT"
	OpDelete = "DELETE"
)

type Record struct {
	Operation string `json:"operation"`
	Key       string `json:"key"`
	Value     string `json:"value,omitempty"`
}

type WAL struct {
	mu           sync.Mutex
	file         *os.File
	syncOnAppend bool
}

// Open opens a WAL with fsync enabled.
// This preserves the existing durable-write behavior.
func Open(path string) (*WAL, error) {
	return OpenWithSync(path, true)
}

// OpenWithSync opens a WAL with configurable fsync behavior.
// Disable sync only for benchmarks or controlled testing.
func OpenWithSync(path string, syncOnAppend bool) (*WAL, error) {
	if path == "" {
		return nil, errors.New("WAL path cannot be empty")
	}

	dir := filepath.Dir(path)

	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("create WAL directory: %w", err)
	}

	file, err := os.OpenFile(
		path,
		os.O_CREATE|os.O_RDWR|os.O_APPEND,
		0644,
	)
	if err != nil {
		return nil, fmt.Errorf("open WAL: %w", err)
	}

	return &WAL{
		file:         file,
		syncOnAppend: syncOnAppend,
	}, nil
}

func (w *WAL) Append(record Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if record.Key == "" {
		return errors.New("WAL key cannot be empty")
	}

	if record.Operation != OpPut && record.Operation != OpDelete {
		return errors.New("invalid WAL operation")
	}

	data, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("encode WAL record: %w", err)
	}

	data = append(data, '\n')

	n, err := w.file.Write(data)
	if err != nil {
		return fmt.Errorf("write WAL record: %w", err)
	}

	if n != len(data) {
		return io.ErrShortWrite
	}

	if w.syncOnAppend {
		if err := w.file.Sync(); err != nil {
			return fmt.Errorf("sync WAL: %w", err)
		}
	}

	return nil
}

func (w *WAL) Replay() ([]Record, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("seek WAL: %w", err)
	}

	reader := bufio.NewReader(w.file)
	var records []Record
	var validOffset int64

	for {
		line, err := reader.ReadBytes('\n')

		if err == io.EOF {
			// Ignore and remove an incomplete final record.
			if len(line) > 0 {
				if truncateErr := w.file.Truncate(validOffset); truncateErr != nil {
					return nil, fmt.Errorf("truncate incomplete WAL record: %w", truncateErr)
				}
			}
			break
		}

		if err != nil {
			return nil, fmt.Errorf("read WAL: %w", err)
		}

		var record Record

		if err := json.Unmarshal(line, &record); err != nil {
			return nil, fmt.Errorf("corrupt WAL at byte %d: %w", validOffset, err)
		}

		if record.Key == "" ||
			(record.Operation != OpPut && record.Operation != OpDelete) {
			return nil, fmt.Errorf("invalid WAL record at byte %d", validOffset)
		}

		records = append(records, record)
		validOffset += int64(len(line))
	}

	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		return nil, fmt.Errorf("seek WAL end: %w", err)
	}

	return records, nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.file.Close()
}
