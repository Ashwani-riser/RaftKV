package raft

import "testing"

func TestIsLogEntryCurrent(t *testing.T) {
	node := NewNode("node1", []string{"node2"})

	node.mu.Lock()
	node.log = append(node.log, LogEntry{
		Index:   1,
		Term:    2,
		Command: []byte("PUT:name:Ashwani"),
	})
	node.mu.Unlock()

	tests := []struct {
		name    string
		index   uint64
		term    uint64
		command []byte
		want    bool
	}{
		{
			name:    "matching entry",
			index:   1,
			term:    2,
			command: []byte("PUT:name:Ashwani"),
			want:    true,
		},
		{
			name:    "wrong term",
			index:   1,
			term:    3,
			command: []byte("PUT:name:Ashwani"),
			want:    false,
		},
		{
			name:    "different command",
			index:   1,
			term:    2,
			command: []byte("PUT:name:Rahul"),
			want:    false,
		},
		{
			name:    "missing index",
			index:   2,
			term:    2,
			command: []byte("PUT:name:Ashwani"),
			want:    false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := node.IsLogEntryCurrent(
				tt.index,
				tt.term,
				tt.command,
			)

			if got != tt.want {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
		})
	}
}
