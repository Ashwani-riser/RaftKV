package raft

import "testing"

func TestRandomElectionTimeoutRange(t *testing.T) {
	for i := 0; i < 1000; i++ {
		timeout := RandomElectionTimeout()

		if timeout < minElectionTimeout {
			t.Fatalf("timeout too small: %v", timeout)
		}

		if timeout >= maxElectionTimeout {
			t.Fatalf("timeout too large: %v", timeout)
		}
	}
}
