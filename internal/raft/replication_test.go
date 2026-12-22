package raft

import (
	"encoding/json"
	"errors"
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

type failFirstPutStateMachine struct {
	*testStateMachine
	putAttempts int
}

func newFailFirstPutStateMachine() *failFirstPutStateMachine {
	return &failFirstPutStateMachine{
		testStateMachine: newTestStateMachine(),
	}
}

func (s *failFirstPutStateMachine) Put(key, value string) error {
	s.putAttempts++

	if s.putAttempts == 1 {
		return errors.New("simulated state machine failure")
	}

	return s.testStateMachine.Put(key, value)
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

// Records outgoing AppendEntries requests for testing retry behavior.
type recordingTransport struct {
	Transport
	appendRequests []AppendEntriesArgs
}

func (r *recordingTransport) AppendEntries(
	targetID string,
	args AppendEntriesArgs,
) (AppendEntriesReply, error) {
	r.appendRequests = append(r.appendRequests, args)
	return r.Transport.AppendEntries(targetID, args)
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

func TestReplicateToPeerActuallyRetriesAfterRejection(t *testing.T) {
	baseTransport := NewInMemoryTransport()

	leader := NewNode("leader", []string{"follower"})
	follower := NewNode("follower", []string{"leader"})

	baseTransport.RegisterNode(leader)
	baseTransport.RegisterNode(follower)

	recorder := &recordingTransport{
		Transport: baseTransport,
	}

	leader.SetTransport(recorder)

	// Follower has a conflicting entry at index 1.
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

	leader.replicateToPeer(2, "follower", make(chan struct{}))

	// First request must be rejected, second must retry.
	if len(recorder.appendRequests) != 2 {
		t.Fatalf(
			"expected exactly 2 AppendEntries requests, got %d",
			len(recorder.appendRequests),
		)
	}

	first := recorder.appendRequests[0]
	second := recorder.appendRequests[1]

	if first.PrevLogIndex != 1 || first.PrevLogTerm != 2 {
		t.Fatalf(
			"unexpected first request: prevIndex=%d prevTerm=%d",
			first.PrevLogIndex,
			first.PrevLogTerm,
		)
	}

	if second.PrevLogIndex != 0 {
		t.Fatalf(
			"expected retry from index 0, got %d",
			second.PrevLogIndex,
		)
	}

	if len(second.Entries) != 2 {
		t.Fatalf(
			"expected 2 entries in retry, got %d",
			len(second.Entries),
		)
	}

	follower.mu.Lock()
	gotLog := append([]LogEntry(nil), follower.log...)
	follower.mu.Unlock()

	expectedLog := []LogEntry{
		{Index: 1, Term: 2, Command: []byte("PUT NEW")},
		{Index: 2, Term: 2, Command: []byte("PUT B")},
	}

	if !reflect.DeepEqual(gotLog, expectedLog) {
		t.Fatalf("expected follower log %+v, got %+v", expectedLog, gotLog)
	}

	leader.mu.Lock()
	defer leader.mu.Unlock()

	if leader.matchIndex["follower"] != 2 {
		t.Fatalf(
			"expected matchIndex 2, got %d",
			leader.matchIndex["follower"],
		)
	}

	if leader.nextIndex["follower"] != 3 {
		t.Fatalf(
			"expected nextIndex 3, got %d",
			leader.nextIndex["follower"],
		)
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

func TestReplicateToPeerDoesNotAdvanceProgressOnTransportFailure(t *testing.T) {
	transport := NewInMemoryTransport()

	leader := NewNode("leader", []string{"follower"})
	follower := NewNode("follower", []string{"leader"})

	transport.RegisterNode(leader)
	transport.RegisterNode(follower)

	leader.SetTransport(transport)

	leader.mu.Lock()
	leader.state = Leader
	leader.currentTerm = 2
	leader.log = []LogEntry{
		{Index: 1, Term: 2, Command: []byte("PUT A")},
		{Index: 2, Term: 2, Command: []byte("PUT B")},
	}
	leader.nextIndex["follower"] = 1
	leader.matchIndex["follower"] = 0
	leader.mu.Unlock()

	// Drop all messages addressed to follower.
	transport.DropMessages("follower", true)

	leader.replicateToPeer(2, "follower", make(chan struct{}))

	leader.mu.Lock()
	defer leader.mu.Unlock()

	if leader.matchIndex["follower"] != 0 {
		t.Fatalf(
			"matchIndex advanced despite transport failure: got %d",
			leader.matchIndex["follower"],
		)
	}

	if leader.nextIndex["follower"] != 1 {
		t.Fatalf(
			"nextIndex changed despite transport failure: got %d",
			leader.nextIndex["follower"],
		)
	}
}

func TestReplicateToPeerRecoversAfterTransportRestored(t *testing.T) {
	transport := NewInMemoryTransport()

	leader := NewNode("leader", []string{"follower"})
	follower := NewNode("follower", []string{"leader"})

	transport.RegisterNode(leader)
	transport.RegisterNode(follower)

	leader.SetTransport(transport)

	leader.mu.Lock()
	leader.state = Leader
	leader.currentTerm = 2
	leader.log = []LogEntry{
		{Index: 1, Term: 2, Command: []byte("PUT A")},
		{Index: 2, Term: 2, Command: []byte("PUT B")},
	}
	leader.nextIndex["follower"] = 1
	leader.matchIndex["follower"] = 0
	leader.mu.Unlock()

	stop := make(chan struct{})

	transport.DropMessages("follower", true)

	leader.replicateToPeer(2, "follower", stop)

	leader.mu.Lock()
	if leader.matchIndex["follower"] != 0 {
		leader.mu.Unlock()
		t.Fatal("matchIndex should remain 0 while network is unavailable")
	}
	leader.mu.Unlock()

	// Restore network.
	transport.DropMessages("follower", false)

	// Simulate next heartbeat replication attempt.
	leader.replicateToPeer(2, "follower", stop)

	leader.mu.Lock()
	defer leader.mu.Unlock()

	if leader.matchIndex["follower"] != 2 {
		t.Fatalf("expected matchIndex 2 after recovery, got %d", leader.matchIndex["follower"])
	}

	if leader.nextIndex["follower"] != 3 {
		t.Fatalf("expected nextIndex 3 after recovery, got %d", leader.nextIndex["follower"])
	}
}

func TestLeaderRetriesFailedCommittedApply(t *testing.T) {
	transport := NewInMemoryTransport()

	leader := NewNode("leader", []string{"follower"})
	follower := NewNode("follower", []string{"leader"})

	transport.RegisterNode(leader)
	transport.RegisterNode(follower)
	leader.SetTransport(transport)

	sm := newFailFirstPutStateMachine()
	if err := leader.SetStateMachine(sm); err != nil {
		t.Fatal(err)
	}

	leader.mu.Lock()
	leader.state = Leader
	leader.currentTerm = 2
	leader.log = []LogEntry{
		{
			Index: 1,
			Term:  2,
			Command: testCommand(t, Command{
				Type:  "PUT",
				Key:   "name",
				Value: "Ashwani",
			}),
		},
	}
	leader.nextIndex["follower"] = 1
	leader.mu.Unlock()

	stop := make(chan struct{})

	// First replication: commit succeeds, apply fails.
	leader.replicateToPeer(2, "follower", stop)

	leader.mu.Lock()
	if leader.commitIndex != 1 {
		t.Fatalf("expected commitIndex 1, got %d", leader.commitIndex)
	}
	if leader.lastApplied != 0 {
		t.Fatalf("expected lastApplied 0, got %d", leader.lastApplied)
	}
	leader.mu.Unlock()

	// Second replication: same committed entry should be applied again.
	leader.replicateToPeer(2, "follower", stop)

	leader.mu.Lock()
	defer leader.mu.Unlock()

	if sm.putAttempts != 2 {
		t.Fatalf("expected 2 Put attempts, got %d", sm.putAttempts)
	}

	if leader.lastApplied != 1 {
		t.Fatalf("expected lastApplied 1, got %d", leader.lastApplied)
	}

	if sm.data["name"] != "Ashwani" {
		t.Fatalf("expected name Ashwani, got %q", sm.data["name"])
	}

	if leader.lastApplyErr != nil {
		t.Fatalf("expected no apply error after retry, got %v", leader.lastApplyErr)
	}
}
