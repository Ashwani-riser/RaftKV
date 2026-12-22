package raft

import (
	"errors"
	"math/rand"
	"sync"
	"time"
)

type State int

const (
	Follower State = iota
	Candidate
	Leader
)

const (
	minElectionTimeout = 150 * time.Millisecond
	maxElectionTimeout = 300 * time.Millisecond
	heartbeatInterval  = 50 * time.Millisecond
)

var ErrTransportUnavailable = errors.New("raft transport unavailable")

type RequestVoteArgs struct {
	Term        uint64
	CandidateID string
}

type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term     uint64
	LeaderID string
}

type AppendEntriesReply struct {
	Term    uint64
	Success bool
}

type Transport interface {
	RequestVote(
		targetID string,
		args RequestVoteArgs,
	) (RequestVoteReply, error)

	AppendEntries(
		targetID string,
		args AppendEntriesArgs,
	) (AppendEntriesReply, error)
}

type Node struct {
	mu         sync.Mutex
	electionMu sync.Mutex

	id    string
	state State

	currentTerm uint64
	votedFor    string

	votesReceived map[string]bool
	peers         []string

	transport Transport

	electionTimer           *time.Timer
	electionTimerGeneration uint64
	electionTimerEnabled    bool

	heartbeatStop chan struct{}

	started bool
	stopped bool
}

func NewNode(id string, peers []string) *Node {
	return &Node{
		id:            id,
		state:         Follower,
		votesReceived: make(map[string]bool),
		peers:         peers,
	}
}

func RandomElectionTimeout() time.Duration {
	return minElectionTimeout +
		time.Duration(rand.Int63n(int64(maxElectionTimeout-minElectionTimeout)))
}

func (n *Node) SetTransport(transport Transport) {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.transport = transport
}

// Start starts the node's election timer.
// Call this after configuring the node's transport.
func (n *Node) Start() {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.started && !n.stopped {
		return
	}

	n.started = true
	n.stopped = false

	if n.state != Leader {
		n.electionTimerEnabled = true
		n.resetElectionTimerLocked()
	}
}

// Stop shuts down the node's election timer and heartbeat loop.
func (n *Node) Stop() {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.started = false
	n.stopped = true
	n.electionTimerEnabled = false
	n.electionTimerGeneration++

	if n.electionTimer != nil {
		n.electionTimer.Stop()
		n.electionTimer = nil
	}

	n.stopHeartbeatLocked()
}

// resetElectionTimerLocked must be called while holding n.mu.
func (n *Node) resetElectionTimerLocked() {
	if !n.electionTimerEnabled || n.stopped {
		return
	}

	if n.electionTimer != nil {
		n.electionTimer.Stop()
	}

	n.electionTimerGeneration++
	generation := n.electionTimerGeneration

	n.electionTimer = time.AfterFunc(
		RandomElectionTimeout(),
		func() {
			n.mu.Lock()

			if generation != n.electionTimerGeneration ||
				!n.electionTimerEnabled ||
				n.stopped ||
				n.state == Leader {
				n.mu.Unlock()
				return
			}

			n.mu.Unlock()

			n.RunElection()

			n.mu.Lock()
			if generation == n.electionTimerGeneration &&
				n.electionTimerEnabled &&
				!n.stopped &&
				n.state != Leader {
				n.resetElectionTimerLocked()
			}
			n.mu.Unlock()
		},
	)
}

// enableElectionTimerLocked enables and resets the election timer.
// Must be called while holding n.mu.
func (n *Node) enableElectionTimerLocked() {
	if !n.started || n.stopped {
		return
	}

	n.electionTimerEnabled = true
	n.resetElectionTimerLocked()
}

// StartElectionTimer enables and starts the election timer.
func (n *Node) StartElectionTimer() {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.stopped || n.state == Leader {
		return
	}

	n.started = true
	n.electionTimerEnabled = true
	n.resetElectionTimerLocked()
}

// StopElectionTimer disables and stops the election timer.
func (n *Node) StopElectionTimer() {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.electionTimerEnabled = false
	n.electionTimerGeneration++

	if n.electionTimer != nil {
		n.electionTimer.Stop()
		n.electionTimer = nil
	}
}

// startHeartbeatLocked must be called while holding n.mu.
func (n *Node) startHeartbeatLocked() {
	if n.state != Leader || n.heartbeatStop != nil || n.stopped {
		return
	}

	stop := make(chan struct{})
	n.heartbeatStop = stop

	term := n.currentTerm
	go n.heartbeatLoop(term, stop)
}

// stopHeartbeatLocked must be called while holding n.mu.
func (n *Node) stopHeartbeatLocked() {
	if n.heartbeatStop == nil {
		return
	}

	close(n.heartbeatStop)
	n.heartbeatStop = nil
}

func (n *Node) heartbeatLoop(term uint64, stop <-chan struct{}) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			return

		case <-ticker.C:
			n.mu.Lock()

			if n.stopped || n.state != Leader || n.currentTerm != term {
				n.mu.Unlock()
				return
			}

			transport := n.transport
			peers := append([]string(nil), n.peers...)
			leaderID := n.id

			n.mu.Unlock()

			if transport == nil {
				continue
			}

			args := AppendEntriesArgs{
				Term:     term,
				LeaderID: leaderID,
			}

			for _, peerID := range peers {
				select {
				case <-stop:
					return
				default:
				}

				reply, err := transport.AppendEntries(peerID, args)
				if err != nil {
					continue
				}

				if reply.Term > term {
					n.RecordVote(reply.Term, peerID)
					return
				}
			}
		}
	}
}

// StartElection starts a new election and returns the new term.
// If the node is stopped, it returns the current term without starting.
func (n *Node) StartElection() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.stopped {
		return n.currentTerm
	}

	n.state = Candidate
	n.currentTerm++

	n.votedFor = n.id
	n.votesReceived = make(map[string]bool)
	n.votesReceived[n.id] = true

	return n.currentTerm
}

func (n *Node) RunElection() bool {
	n.electionMu.Lock()
	defer n.electionMu.Unlock()

	n.mu.Lock()

	if n.stopped {
		n.mu.Unlock()
		return false
	}

	// Start a new election atomically.
	n.state = Candidate
	n.currentTerm++
	term := n.currentTerm

	n.votedFor = n.id
	n.votesReceived = make(map[string]bool)
	n.votesReceived[n.id] = true

	transport := n.transport
	peers := append([]string(nil), n.peers...)
	candidateID := n.id

	clusterSize := len(peers) + 1
	majority := clusterSize/2 + 1

	if len(n.votesReceived) >= majority {
		n.state = Leader
		n.startHeartbeatLocked()
		n.mu.Unlock()

		n.StopElectionTimer()
		return true
	}

	n.mu.Unlock()

	if transport == nil {
		return false
	}

	args := RequestVoteArgs{
		Term:        term,
		CandidateID: candidateID,
	}

	for _, peerID := range peers {
		reply, err := transport.RequestVote(peerID, args)
		if err != nil {
			continue
		}

		if reply.Term > term {
			n.RecordVote(reply.Term, peerID)
			return false
		}

		if reply.VoteGranted {
			n.RecordVote(reply.Term, peerID)
		}
	}

	n.mu.Lock()
	won := !n.stopped && n.state == Leader && n.currentTerm == term
	n.mu.Unlock()

	if won {
		n.StopElectionTimer()
	}

	return won
}

// AppendEntries handles leader heartbeats.
// Log replication will be implemented later.
func (n *Node) AppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := AppendEntriesReply{
		Term:    n.currentTerm,
		Success: false,
	}

	if n.stopped || args.LeaderID == "" || args.LeaderID == n.id {
		return reply
	}

	if args.Term < n.currentTerm {
		return reply
	}

	if args.Term > n.currentTerm {
		n.currentTerm = args.Term
		n.votedFor = ""
		n.votesReceived = make(map[string]bool)
	}

	n.state = Follower
	n.stopHeartbeatLocked()
	n.enableElectionTimerLocked()

	reply.Term = n.currentTerm
	reply.Success = true

	return reply
}

func (n *Node) RequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := RequestVoteReply{
		Term:        n.currentTerm,
		VoteGranted: false,
	}

	if n.stopped || args.CandidateID == "" || args.CandidateID == n.id {
		return reply
	}

	if args.Term < n.currentTerm {
		return reply
	}

	if args.Term > n.currentTerm {
		n.currentTerm = args.Term
		n.state = Follower
		n.votedFor = ""
		n.votesReceived = make(map[string]bool)
		n.stopHeartbeatLocked()
	}

	if n.votedFor == "" || n.votedFor == args.CandidateID {
		n.votedFor = args.CandidateID
		n.state = Follower
		n.stopHeartbeatLocked()
		reply.VoteGranted = true

		n.enableElectionTimerLocked()
	}

	reply.Term = n.currentTerm
	return reply
}

func (n *Node) RecordVote(term uint64, voterID string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.stopped {
		return false
	}

	if term > n.currentTerm {
		n.currentTerm = term
		n.state = Follower
		n.votedFor = ""
		n.votesReceived = make(map[string]bool)
		n.stopHeartbeatLocked()

		n.enableElectionTimerLocked()
		return false
	}

	if term != n.currentTerm || n.state != Candidate {
		return false
	}

	if voterID == "" || voterID == n.id {
		return false
	}

	isPeer := false
	for _, peer := range n.peers {
		if peer == voterID {
			isPeer = true
			break
		}
	}

	if !isPeer || n.votesReceived[voterID] {
		return false
	}

	n.votesReceived[voterID] = true

	clusterSize := len(n.peers) + 1
	majority := clusterSize/2 + 1

	if len(n.votesReceived) >= majority {
		n.state = Leader
		n.startHeartbeatLocked()
		return true
	}

	return false
}

func (n *Node) GetState() State {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.state
}
