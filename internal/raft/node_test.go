package raft

import "testing"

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
