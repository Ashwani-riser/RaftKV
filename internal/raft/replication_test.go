package raft

import (
	"encoding/json"
	"reflect"
	"testing"
)

type testStateMachine struct {
	data map[string]string
}

func newTestStateMachine() *testStateMachine {
	return &testStateMachine{
		data: make(map[string]string),
	}
}

func (s *testStateMachine) Put(key, value string) error {
	s.data[key] = value
	return nil
}

func (s *testStateMachine) Delete(key string) error {
	delete(s.data, key)
	return nil
}

func testCommand(t *testing.T, command Command) []byte {
	t.Helper()

	data, err := json.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}

	return data
}

func TestReplicateToPeerUpdatesProgress(t *testing.T) {
	transport := NewInMemoryTransport()

	leader := NewNode("leader", []string{"follower"})
	follower := NewNode("follower", []string{"leader"})

	transport.RegisterNode(leader)
	transport.RegisterNode(follower)

	leader.SetTransport(transport)

	leader.mu.Lock()
	leader.state = Leader
	leader.currentTerm = 1
	leader.log = []LogEntry{
		{Index: 1, Term: 1, Command: []byte("PUT A")},
		{Index: 2, Term: 1, Command: []byte("PUT B")},
	}
	leader.nextIndex["follower"] = 1
	leader.matchIndex["follower"] = 0
	leader.mu.Unlock()

	stop := make(chan struct{})

	leader.replicateToPeer(1, "follower", stop)

	follower.mu.Lock()
	gotLog := append([]LogEntry(nil), follower.log...)
	follower.mu.Unlock()

	expectedLog := []LogEntry{
		{Index: 1, Term: 1, Command: []byte("PUT A")},
		{Index: 2, Term: 1, Command: []byte("PUT B")},
	}

	if !reflect.DeepEqual(gotLog, expectedLog) {
		t.Fatalf("expected follower log %+v, got %+v", expectedLog, gotLog)
	}

	leader.mu.Lock()
	defer leader.mu.Unlock()

	if leader.matchIndex["follower"] != 2 {
		t.Fatalf("expected matchIndex 2, got %d", leader.matchIndex["follower"])
	}

	if leader.nextIndex["follower"] != 3 {
		t.Fatalf("expected nextIndex 3, got %d", leader.nextIndex["follower"])
	}
}

func TestReplicateToPeerRetriesAfterConflict(t *testing.T) {
	transport := NewInMemoryTransport()

	leader := NewNode("leader", []string{"follower"})
	follower := NewNode("follower", []string{"leader"})

	transport.RegisterNode(leader)
	transport.RegisterNode(follower)

	leader.SetTransport(transport)

	follower.mu.Lock()
	follower.currentTerm = 2
	follower.log = []LogEntry{
		{Index: 1, Term: 1, Command: []byte("PUT OLD")},
	}
	follower.mu.Unlock()

	leader.mu.Lock()
	leader.state = Leader
	leader.currentTerm = 2
	leader.log = []LogEntry{
		{Index: 1, Term: 2, Command: []byte("PUT NEW")},
		{Index: 2, Term: 2, Command: []byte("PUT B")},
	}
	leader.nextIndex["follower"] = 2
	leader.matchIndex["follower"] = 0
	leader.mu.Unlock()

	stop := make(chan struct{})

	leader.replicateToPeer(2, "follower", stop)

	expectedLog := []LogEntry{
		{Index: 1, Term: 2, Command: []byte("PUT NEW")},
		{Index: 2, Term: 2, Command: []byte("PUT B")},
	}

	follower.mu.Lock()
	gotLog := append([]LogEntry(nil), follower.log...)
	follower.mu.Unlock()

	if !reflect.DeepEqual(gotLog, expectedLog) {
		t.Fatalf("expected follower log %+v, got %+v", expectedLog, gotLog)
	}

	leader.mu.Lock()
	defer leader.mu.Unlock()

	if leader.matchIndex["follower"] != 2 {
		t.Fatalf("expected matchIndex 2, got %d", leader.matchIndex["follower"])
	}

	if leader.nextIndex["follower"] != 3 {
		t.Fatalf("expected nextIndex 3, got %d", leader.nextIndex["follower"])
	}
}

// Leader + one follower form a majority in a 3-node cluster.
func TestLeaderCommitsAndAppliesAfterMajority(t *testing.T) {
	transport := NewInMemoryTransport()

	leader := NewNode("leader", []string{"f1", "f2"})
	f1 := NewNode("f1", []string{"leader"})
	f2 := NewNode("f2", []string{"leader"})

	transport.RegisterNode(leader)
	transport.RegisterNode(f1)
	transport.RegisterNode(f2)

	leader.SetTransport(transport)

	sm := newTestStateMachine()
	if err := leader.SetStateMachine(sm); err != nil {
		t.Fatal(err)
	}

	leader.mu.Lock()
	leader.state = Leader
	leader.currentTerm = 2
	leader.log = []LogEntry{
		{
			Index:   1,
			Term:    2,
			Command: testCommand(t, Command{Type: "PUT", Key: "name", Value: "Ashwani"}),
		},
	}
	leader.nextIndex["f1"] = 1
	leader.nextIndex["f2"] = 1
	leader.mu.Unlock()

	leader.replicateToPeer(2, "f1", make(chan struct{}))

	leader.mu.Lock()
	commitIndex := leader.commitIndex
	lastApplied := leader.lastApplied
	leader.mu.Unlock()

	if commitIndex != 1 {
		t.Fatalf("expected commitIndex 1, got %d", commitIndex)
	}

	if lastApplied != 1 {
		t.Fatalf("expected lastApplied 1, got %d", lastApplied)
	}

	if sm.data["name"] != "Ashwani" {
		t.Fatalf("expected state machine value Ashwani, got %q", sm.data["name"])
	}
}

// A 5-node cluster needs 3 votes/replicas.
// Leader + one follower must not commit.
func TestLeaderDoesNotCommitWithoutMajority(t *testing.T) {
	transport := NewInMemoryTransport()

	leader := NewNode("leader", []string{"f1", "f2", "f3", "f4"})
	f1 := NewNode("f1", []string{"leader"})

	transport.RegisterNode(leader)
	transport.RegisterNode(f1)

	leader.SetTransport(transport)

	sm := newTestStateMachine()
	if err := leader.SetStateMachine(sm); err != nil {
		t.Fatal(err)
	}

	leader.mu.Lock()
	leader.state = Leader
	leader.currentTerm = 2
	leader.log = []LogEntry{
		{
			Index:   1,
			Term:    2,
			Command: testCommand(t, Command{Type: "PUT", Key: "x", Value: "10"}),
		},
	}
	leader.nextIndex["f1"] = 1
	leader.nextIndex["f2"] = 1
	leader.nextIndex["f3"] = 1
	leader.nextIndex["f4"] = 1
	leader.mu.Unlock()

	leader.replicateToPeer(2, "f1", make(chan struct{}))

	leader.mu.Lock()
	commitIndex := leader.commitIndex
	lastApplied := leader.lastApplied
	leader.mu.Unlock()

	if commitIndex != 0 {
		t.Fatalf("expected commitIndex 0 without majority, got %d", commitIndex)
	}

	if lastApplied != 0 {
		t.Fatalf("expected lastApplied 0, got %d", lastApplied)
	}

	if _, exists := sm.data["x"]; exists {
		t.Fatal("command should not be applied without majority")
	}
}

// An old-term entry cannot be directly committed by majority.
// A replicated current-term entry commits both entries.
func TestFigure8CurrentTermEntryCommitsPreviousEntries(t *testing.T) {
	transport := NewInMemoryTransport()

	leader := NewNode("leader", []string{"f1", "f2"})
	f1 := NewNode("f1", []string{"leader"})
	f2 := NewNode("f2", []string{"leader"})

	transport.RegisterNode(leader)
	transport.RegisterNode(f1)
	transport.RegisterNode(f2)

	leader.SetTransport(transport)

	sm := newTestStateMachine()
	if err := leader.SetStateMachine(sm); err != nil {
		t.Fatal(err)
	}

	leader.mu.Lock()
	leader.state = Leader
	leader.currentTerm = 2
	leader.log = []LogEntry{
		{
			Index:   1,
			Term:    1,
			Command: testCommand(t, Command{Type: "PUT", Key: "old", Value: "entry"}),
		},
	}
	leader.nextIndex["f1"] = 1
	leader.nextIndex["f2"] = 1
	leader.mu.Unlock()

	// Replicate only the old-term entry to one follower.
	leader.replicateToPeer(2, "f1", make(chan struct{}))

	leader.mu.Lock()
	commitIndex := leader.commitIndex
	leader.mu.Unlock()

	if commitIndex != 0 {
		t.Fatalf("old-term entry must not be directly committed, got %d", commitIndex)
	}

	// Append a current-term entry.
	leader.mu.Lock()
	leader.log = append(leader.log, LogEntry{
		Index:   2,
		Term:    2,
		Command: testCommand(t, Command{Type: "PUT", Key: "current", Value: "entry"}),
	})
	leader.mu.Unlock()

	leader.replicateToPeer(2, "f1", make(chan struct{}))

	leader.mu.Lock()
	commitIndex = leader.commitIndex
	lastApplied := leader.lastApplied
	leader.mu.Unlock()

	if commitIndex != 2 {
		t.Fatalf("expected both entries committed, got commitIndex %d", commitIndex)
	}

	if lastApplied != 2 {
		t.Fatalf("expected both entries applied, got lastApplied %d", lastApplied)
	}

	if sm.data["old"] != "entry" || sm.data["current"] != "entry" {
		t.Fatalf("expected both commands applied, got %+v", sm.data)
	}
}

// A follower applies committed entries after receiving LeaderCommit.
func TestFollowerAppliesEntriesAfterLeaderCommit(t *testing.T) {
	follower := NewNode("follower", []string{"leader"})

	sm := newTestStateMachine()
	if err := follower.SetStateMachine(sm); err != nil {
		t.Fatal(err)
	}

	args := AppendEntriesArgs{
		Term:         2,
		LeaderID:     "leader",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries: []LogEntry{
			{
				Index:   1,
				Term:    2,
				Command: testCommand(t, Command{Type: "PUT", Key: "language", Value: "Go"}),
			},
		},
		LeaderCommit: 1,
	}

	reply := follower.AppendEntries(args)
	if !reply.Success {
		t.Fatal("expected AppendEntries to succeed")
	}

	follower.mu.Lock()
	commitIndex := follower.commitIndex
	lastApplied := follower.lastApplied
	follower.mu.Unlock()

	if commitIndex != 1 || lastApplied != 1 {
		t.Fatalf(
			"expected commitIndex=1 and lastApplied=1, got %d and %d",
			commitIndex,
			lastApplied,
		)
	}

	if sm.data["language"] != "Go" {
		t.Fatalf("expected language Go, got %q", sm.data["language"])
	}
}
