package raft

import (
	"encoding/json"
	"testing"
)

func TestRequestVoteRejectsOlderTerm(t *testing.T) {
	node := NewNode("N1", nil)

	node.currentTerm = 5

	reply := node.RequestVote(RequestVoteArgs{
		Term:        4,
		CandidateID: "N2",
	})

	if reply.VoteGranted {
		t.Fatal("expected vote to be rejected")
	}

	if reply.Term != 5 {
		t.Fatalf("expected term 5, got %d", reply.Term)
	}
}

func TestRequestVoteUpdatesNewerTerm(t *testing.T) {
	node := NewNode("N1", nil)

	node.currentTerm = 2
	node.state = Candidate

	reply := node.RequestVote(RequestVoteArgs{
		Term:        3,
		CandidateID: "N2",
	})

	if !reply.VoteGranted {
		t.Fatal("expected vote to be granted")
	}

	if node.currentTerm != 3 {
		t.Fatalf("expected term 3, got %d", node.currentTerm)
	}

	if node.state != Follower {
		t.Fatal("expected node to become follower")
	}
}

func TestRequestVoteGrantsFirstVote(t *testing.T) {
	node := NewNode("N1", nil)

	reply := node.RequestVote(RequestVoteArgs{
		Term:        1,
		CandidateID: "N2",
	})

	if !reply.VoteGranted {
		t.Fatal("expected vote to be granted")
	}

	if node.votedFor != "N2" {
		t.Fatalf("expected votedFor N2, got %s", node.votedFor)
	}
}

func TestRequestVoteRejectsSecondCandidate(t *testing.T) {
	node := NewNode("N1", nil)

	node.currentTerm = 5
	node.votedFor = "N2"

	reply := node.RequestVote(RequestVoteArgs{
		Term:        5,
		CandidateID: "N3",
	})

	if reply.VoteGranted {
		t.Fatal("expected vote to be rejected")
	}
}

func TestRequestVoteAllowsSameCandidateAgain(t *testing.T) {
	node := NewNode("N1", nil)

	node.currentTerm = 5
	node.votedFor = "N2"

	reply := node.RequestVote(RequestVoteArgs{
		Term:        5,
		CandidateID: "N2",
	})

	if !reply.VoteGranted {
		t.Fatal("expected duplicate request from same candidate to be granted")
	}
}

func TestRequestVoteResetsVoteOnNewTerm(t *testing.T) {
	node := NewNode("N1", nil)

	node.currentTerm = 5
	node.votedFor = "N2"

	reply := node.RequestVote(RequestVoteArgs{
		Term:        6,
		CandidateID: "N3",
	})

	if !reply.VoteGranted {
		t.Fatal("expected vote to be granted in new term")
	}

	if node.votedFor != "N3" {
		t.Fatalf("expected votedFor N3, got %s", node.votedFor)
	}

	if node.currentTerm != 6 {
		t.Fatalf("expected term 6, got %d", node.currentTerm)
	}
}

func TestRecordVoteBecomesLeaderAfterMajority(t *testing.T) {
	node := NewNode("N2", []string{"N1", "N3", "N4", "N5"})

	term := node.StartElection()

	if node.RecordVote(term, "N1") {
		t.Fatal("should not become leader with only 2 votes")
	}

	if !node.RecordVote(term, "N3") {
		t.Fatal("expected node to become leader after majority")
	}

	if node.GetState() != Leader {
		t.Fatal("expected Leader state")
	}
}

func TestRecordVoteIgnoresDuplicateVote(t *testing.T) {
	node := NewNode("N2", []string{"N1", "N3", "N4", "N5"})

	term := node.StartElection()

	node.RecordVote(term, "N1")

	if node.RecordVote(term, "N1") {
		t.Fatal("duplicate vote must not count")
	}

	if node.GetState() != Candidate {
		t.Fatal("expected Candidate state")
	}
}

func TestRecordVoteRejectsOldTerm(t *testing.T) {
	node := NewNode("N2", []string{"N1", "N3", "N4", "N5"})

	term := node.StartElection()

	if node.RecordVote(term-1, "N1") {
		t.Fatal("old term vote must be rejected")
	}
}

func TestRecordVoteStepsDownOnHigherTerm(t *testing.T) {
	node := NewNode("N2", []string{"N1", "N3", "N4", "N5"})

	node.StartElection()

	node.RecordVote(2, "N1")

	if node.GetState() != Follower {
		t.Fatal("expected Follower after receiving higher term")
	}
}
func TestGetLeaderIDAfterElection(t *testing.T) {
	node := NewNode("N1", nil)

	if !node.RunElection() {
		t.Fatal("expected single-node election to succeed")
	}

	if got := node.GetLeaderID(); got != "N1" {
		t.Fatalf("expected leader ID N1, got %q", got)
	}
}

func TestStartElectionClearsOldLeaderHint(t *testing.T) {
	node := NewNode("N1", []string{"N2"})
	node.leaderID = "N2"

	node.StartElection()

	if got := node.GetLeaderID(); got != "" {
		t.Fatalf("expected empty leader ID, got %q", got)
	}
}

func TestAppendEntriesUpdatesLeaderID(t *testing.T) {
	node := NewNode("N1", nil)

	reply := node.AppendEntries(AppendEntriesArgs{
		Term:         1,
		LeaderID:     "N2",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
	})

	if !reply.Success {
		t.Fatal("expected AppendEntries to succeed")
	}

	if got := node.GetLeaderID(); got != "N2" {
		t.Fatalf("expected leader ID N2, got %q", got)
	}
}

func TestRequestVoteHigherTermClearsLeaderHint(t *testing.T) {
	node := NewNode("N1", nil)
	node.leaderID = "N2"
	node.currentTerm = 1

	reply := node.RequestVote(RequestVoteArgs{
		Term:        2,
		CandidateID: "N3",
	})

	if !reply.VoteGranted {
		t.Fatal("expected vote to be granted")
	}

	if got := node.GetLeaderID(); got != "" {
		t.Fatalf("expected empty leader ID, got %q", got)
	}
}

func TestRecordVoteHigherTermClearsLeaderHint(t *testing.T) {
	node := NewNode("N1", []string{"N2"})
	node.leaderID = "N3"
	node.currentTerm = 1

	if node.RecordVote(2, "N2") {
		t.Fatal("should not become leader after receiving higher term")
	}

	if got := node.GetLeaderID(); got != "" {
		t.Fatalf("expected empty leader ID, got %q", got)
	}
}

func TestGetID(t *testing.T) {
	node := NewNode("node1", nil)

	if got := node.GetID(); got != "node1" {
		t.Fatalf("GetID() = %q, want %q", got, "node1")
	}
}

func TestEncodeCommandGET(t *testing.T) {
	command := Command{
		Type: "GET",
		Key:  "name",
	}

	data, err := EncodeCommand(command)
	if err != nil {
		t.Fatalf("EncodeCommand GET failed: %v", err)
	}

	var decoded Command
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("json.Unmarshal failed: %v", err)
	}

	if decoded.Type != "GET" || decoded.Key != "name" {
		t.Fatalf("unexpected decoded command: %+v", decoded)
	}
}
