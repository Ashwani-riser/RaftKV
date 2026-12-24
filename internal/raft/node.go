package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"strings"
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
	minElectionTimeout = 800 * time.Millisecond
	maxElectionTimeout = 1200 * time.Millisecond
	heartbeatInterval  = 100 * time.Millisecond
)

var ErrTransportUnavailable = errors.New("raft transport unavailable")

type LogEntry struct {
	Index   uint64
	Term    uint64
	Command []byte
}

// StateMachine applies committed Raft commands to the application data store.
type StateMachine interface {
	Put(key string, value string) error
	Delete(key string) error
}

// CommandApplier optionally receives the complete committed command.
type CommandApplier interface {
	ApplyCommand(command Command) error
}

// Command is the JSON payload stored inside a Raft log entry.
type Command struct {
	Type     string `json:"type"`
	Key      string `json:"key"`
	Value    string `json:"value,omitempty"`
	ClientID string `json:"client_id,omitempty"`
	Seq      uint64 `json:"seq,omitempty"`
}

// EncodeCommand serializes a command for appending to the Raft log.
func EncodeCommand(command Command) ([]byte, error) {
	command.Type = strings.ToUpper(strings.TrimSpace(command.Type))

	if command.Key == "" {
		return nil, errors.New("command key cannot be empty")
	}

	switch command.Type {
	case "PUT", "DELETE", "GET":
		// Supported operations.
	default:
		return nil, fmt.Errorf("unsupported command type %q", command.Type)
	}

	return json.Marshal(command)
}

type RequestVoteArgs struct {
	Term         uint64
	CandidateID  string
	LastLogIndex uint64
	LastLogTerm  uint64
}

type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []LogEntry
	LeaderCommit uint64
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

	id       string
	state    State
	leaderID string // Best-known leader for the current term; empty when unknown.

	currentTerm uint64
	votedFor    string

	log []LogEntry

	// Commit/application progress. Index zero means no entry is committed/applied.
	commitIndex  uint64
	lastApplied  uint64
	stateMachine StateMachine
	lastApplyErr error
	applyNotify  chan struct{}

	// Leader replication progress.
	nextIndex  map[string]uint64
	matchIndex map[string]uint64

	votesReceived map[string]bool
	peers         []string

	transport Transport

	// Persistence
	persister      Persister
	persistenceErr error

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
		log:           make([]LogEntry, 0),
		nextIndex:     make(map[string]uint64),
		matchIndex:    make(map[string]uint64),
		votesReceived: make(map[string]bool),
		peers:         peers,

		// Initialize apply notification channel.
		applyNotify: make(chan struct{}, 1),
	}
}

// SetStateMachine attaches the application store and applies any entries
// that were committed before the state machine was attached.
func (n *Node) SetStateMachine(stateMachine StateMachine) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.stateMachine = stateMachine
	return n.applyCommittedEntriesLocked()
}

// applyCommittedEntriesLocked applies committed entries in index order.
// Caller must hold n.mu.
func (n *Node) applyCommittedEntriesLocked() error {
	if n.stateMachine == nil {
		return nil
	}

	for n.lastApplied < n.commitIndex {
		nextIndex := n.lastApplied + 1
		position := n.findLogEntry(nextIndex)
		if position == -1 {
			err := fmt.Errorf("committed log entry %d is missing", nextIndex)
			n.lastApplyErr = err
			return err
		}

		var command Command
		if err := json.Unmarshal(n.log[position].Command, &command); err != nil {
			err = fmt.Errorf("decode command at log index %d: %w", nextIndex, err)
			n.lastApplyErr = err
			return err
		}

		command.Type = strings.ToUpper(strings.TrimSpace(command.Type))
		if command.Key == "" {
			err := fmt.Errorf("command at log index %d has an empty key", nextIndex)
			n.lastApplyErr = err
			return err
		}
		var err error

		if applier, ok := n.stateMachine.(CommandApplier); ok {
			err = applier.ApplyCommand(command)
		} else {
			switch command.Type {
			case "PUT":
				err = n.stateMachine.Put(command.Key, command.Value)
			case "DELETE":
				err = n.stateMachine.Delete(command.Key)
			default:
				err = fmt.Errorf(
					"unsupported command type %q at log index %d",
					command.Type,
					nextIndex,
				)
			}
		}
		if err != nil {
			err = fmt.Errorf("apply log index %d: %w", nextIndex, err)
			n.lastApplyErr = err
			return err
		}

		n.lastApplied = nextIndex

		// Notify subscribers that a committed entry has been applied.
		select {
		case n.applyNotify <- struct{}{}:
		default:
		}
	}

	n.lastApplyErr = nil
	return nil
}

// LastApplyError reports the most recent state-machine application error.
func (n *Node) LastApplyError() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.lastApplyErr
}

// advanceCommitIndexLocked applies the Raft Figure 8 rule: only an entry from
// the leader's current term can directly advance commitIndex by majority.
// Committing that entry also commits all preceding entries.
// Caller must hold n.mu.
// advanceCommitIndexLocked applies the Raft Figure 8 rule: only an entry from
// the leader's current term can directly advance commitIndex by majority.
// Committing that entry also commits all preceding entries.
// Caller must hold n.mu.

// advanceCommitIndexLocked applies the Raft Figure 8 rule: only an entry from
// the leader's current term can directly advance commitIndex by majority.
// Committing that entry also commits all preceding entries.
// Caller must hold n.mu.
func (n *Node) advanceCommitIndexLocked() error {
	lastIndex := n.lastLogIndexLocked()
	majority := (len(n.peers)+1)/2 + 1

	for index := lastIndex; index > n.commitIndex; index-- {
		position := n.findLogEntry(index)
		if position == -1 || n.log[position].Term != n.currentTerm {
			continue
		}

		replicated := 1
		for _, peerID := range n.peers {
			if n.matchIndex[peerID] >= index {
				replicated++
			}
		}

		if replicated >= majority {
			n.commitIndex = index
			break
		}
	}

	// Always retry applying committed entries, even if commitIndex
	// did not advance during this replication attempt.
	return n.applyCommittedEntriesLocked()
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

func (n *Node) enableElectionTimerLocked() {
	if !n.started || n.stopped {
		return
	}

	n.electionTimerEnabled = true
	n.resetElectionTimerLocked()
}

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

func (n *Node) startHeartbeatLocked() {
	if n.state != Leader || n.heartbeatStop != nil || n.stopped {
		return
	}

	stop := make(chan struct{})
	n.heartbeatStop = stop

	term := n.currentTerm
	go n.heartbeatLoop(term, stop)
}

func (n *Node) stopHeartbeatLocked() {
	if n.heartbeatStop == nil {
		return
	}

	close(n.heartbeatStop)
	n.heartbeatStop = nil
}

// lastLogIndexLocked returns the last log index.
// Caller must hold n.mu.
func (n *Node) lastLogIndexLocked() uint64 {
	if len(n.log) == 0 {
		return 0
	}

	return n.log[len(n.log)-1].Index
}

// becomeLeaderLocked initializes replication progress.
// Caller must hold n.mu.
func (n *Node) becomeLeaderLocked() {
	n.state = Leader
	log.Printf("[RAFT] Node %s became LEADER (term=%d)", n.id, n.currentTerm)
	n.leaderID = n.id

	lastIndex := n.lastLogIndexLocked()

	n.nextIndex = make(map[string]uint64)
	n.matchIndex = make(map[string]uint64)

	for _, peerID := range n.peers {
		n.nextIndex[peerID] = lastIndex + 1
		n.matchIndex[peerID] = 0
	}

	n.startHeartbeatLocked()
}

// heartbeatLoop periodically replicates entries to all followers.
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

			peers := append([]string(nil), n.peers...)

			n.mu.Unlock()

			for _, peerID := range peers {
				select {
				case <-stop:
					return
				default:
				}

				n.replicateToPeer(term, peerID, stop)
			}
		}
	}
}

// replicateToPeer sends entries to one follower.
// On rejection, it decreases nextIndex and retries.
func (n *Node) replicateToPeer(
	term uint64,
	peerID string,
	stop <-chan struct{},
) {
	for {
		select {
		case <-stop:
			return
		default:
		}

		n.mu.Lock()

		if n.stopped || n.state != Leader || n.currentTerm != term {
			n.mu.Unlock()
			return
		}

		transport := n.transport
		if transport == nil {
			n.mu.Unlock()
			return
		}

		next := n.nextIndex[peerID]
		if next == 0 {
			next = 1
		}

		lastIndex := n.lastLogIndexLocked()
		if next > lastIndex+1 {
			next = lastIndex + 1
		}

		prevLogIndex := next - 1
		var prevLogTerm uint64

		if prevLogIndex > 0 {
			prevPosition := n.findLogEntry(prevLogIndex)

			if prevPosition == -1 {
				n.mu.Unlock()
				return
			}

			prevLogTerm = n.log[prevPosition].Term
		}

		// Copy entries so transport receives an independent slice.
		entries := make([]LogEntry, 0)

		if next <= lastIndex {
			position := n.findLogEntry(next)

			if position == -1 {
				n.mu.Unlock()
				return
			}

			entries = make([]LogEntry, 0, len(n.log)-position)

			for _, entry := range n.log[position:] {
				copied := entry
				copied.Command = append([]byte(nil), entry.Command...)
				entries = append(entries, copied)
			}
		}

		args := AppendEntriesArgs{
			Term:         term,
			LeaderID:     n.id,
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  prevLogTerm,
			Entries:      entries,
			LeaderCommit: n.commitIndex,
		}

		n.mu.Unlock()

		reply, err := transport.AppendEntries(peerID, args)
		if err != nil {
			// Retry on the next heartbeat cycle.
			return
		}

		if reply.Term > term {
			n.RecordVote(reply.Term, peerID)
			return
		}

		n.mu.Lock()

		if n.stopped || n.state != Leader || n.currentTerm != term {
			n.mu.Unlock()
			return
		}

		if reply.Success {
			// Successful AppendEntries confirms the previous
			// log entry and all entries sent in this request.
			replicatedIndex := prevLogIndex + uint64(len(entries))

			if replicatedIndex > n.matchIndex[peerID] {
				n.matchIndex[peerID] = replicatedIndex
			}

			n.nextIndex[peerID] = n.matchIndex[peerID] + 1
			_ = n.advanceCommitIndexLocked()

			n.mu.Unlock()
			return
		}

		// Follower rejected the previous-log consistency check.
		if n.nextIndex[peerID] > 1 {
			n.nextIndex[peerID]--
			n.mu.Unlock()

			// Retry immediately with an earlier previous-log index.
			continue
		}

		n.mu.Unlock()
		return
	}
}

func (n *Node) StartElection() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.stopped {
		return n.currentTerm
	}

	// Backup previous state.
	oldTerm := n.currentTerm
	oldVotedFor := n.votedFor
	oldState := n.state
	oldLeaderID := n.leaderID
	oldVotesReceived := make(map[string]bool, len(n.votesReceived))

	for voterID, voted := range n.votesReceived {
		oldVotesReceived[voterID] = voted
	}

	n.state = Candidate
	n.leaderID = ""
	n.currentTerm++

	n.votedFor = n.id
	n.votesReceived = make(map[string]bool)
	n.votesReceived[n.id] = true

	// Persist term and self-vote before proceeding.
	if err := n.persistLocked(); err != nil {
		n.currentTerm = oldTerm
		n.votedFor = oldVotedFor
		n.state = oldState
		n.leaderID = oldLeaderID
		n.votesReceived = oldVotesReceived

		return n.currentTerm
	}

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

	// Backup the previous state before starting the election.
	oldTerm := n.currentTerm
	oldVotedFor := n.votedFor
	oldState := n.state
	oldLeaderID := n.leaderID
	oldVotesReceived := make(map[string]bool, len(n.votesReceived))

	for voterID, voted := range n.votesReceived {
		oldVotesReceived[voterID] = voted
	}

	n.state = Candidate
	log.Printf("[RAFT] Node %s became CANDIDATE (term=%d)", n.id, n.currentTerm+1)
	n.leaderID = ""
	n.currentTerm++
	term := n.currentTerm

	n.votedFor = n.id
	n.votesReceived = make(map[string]bool)
	n.votesReceived[n.id] = true

	// Persist term and self-vote before requesting votes.
	if err := n.persistLocked(); err != nil {
		// Restore the previous in-memory state.
		n.currentTerm = oldTerm
		n.votedFor = oldVotedFor
		n.state = oldState
		n.leaderID = oldLeaderID
		n.votesReceived = oldVotesReceived

		n.mu.Unlock()
		return false
	}

	transport := n.transport
	peers := append([]string(nil), n.peers...)
	candidateID := n.id

	var lastLogIndex uint64
	var lastLogTerm uint64

	if len(n.log) > 0 {
		lastEntry := n.log[len(n.log)-1]
		lastLogIndex = lastEntry.Index
		lastLogTerm = lastEntry.Term
	}

	clusterSize := len(peers) + 1
	majority := clusterSize/2 + 1

	if len(n.votesReceived) >= majority {
		n.becomeLeaderLocked()
		n.mu.Unlock()

		n.StopElectionTimer()
		return true
	}

	n.mu.Unlock()

	if transport == nil {
		return false
	}

	args := RequestVoteArgs{
		Term:         term,
		CandidateID:  candidateID,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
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

// findLogEntry returns the position of an entry with the given index.
func (n *Node) findLogEntry(index uint64) int {
	for i, entry := range n.log {
		if entry.Index == index {
			return i
		}
	}

	return -1
}

// AppendEntries receives heartbeats or log entries from the leader.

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

	// Validate incoming entry indexes before modifying state.
	expectedIndex := args.PrevLogIndex + 1

	for _, entry := range args.Entries {
		if entry.Index != expectedIndex {
			return reply
		}
		expectedIndex++
	}

	oldTerm := n.currentTerm
	oldVotedFor := n.votedFor

	// Persist a higher term even if log consistency later fails.
	if args.Term > n.currentTerm {
		n.currentTerm = args.Term
		n.votedFor = ""

		if err := n.persistLocked(); err != nil {
			n.currentTerm = oldTerm
			n.votedFor = oldVotedFor
			reply.Term = n.currentTerm
			return reply
		}
	}
	if n.state != Follower {
		log.Printf("[RAFT] Node %s became FOLLOWER (leader=%s, term=%d)",
			n.id, args.LeaderID, args.Term)
	}

	if n.state != Follower || n.leaderID != args.LeaderID {
		log.Printf("[RAFT] Node %s recognized LEADER %s (term=%d)",
			n.id, args.LeaderID, args.Term)
	}

	n.state = Follower
	n.leaderID = args.LeaderID
	n.stopHeartbeatLocked()
	n.enableElectionTimerLocked()

	// Check previous log consistency.
	if args.PrevLogIndex == 0 {
		if args.PrevLogTerm != 0 {
			reply.Term = n.currentTerm
			return reply
		}
	} else {
		prevPosition := n.findLogEntry(args.PrevLogIndex)

		if prevPosition == -1 ||
			n.log[prevPosition].Term != args.PrevLogTerm {
			reply.Term = n.currentTerm
			return reply
		}
	}

	// Never overwrite committed entries.
	for _, entry := range args.Entries {
		position := n.findLogEntry(entry.Index)

		if position != -1 &&
			n.log[position].Term != entry.Term &&
			entry.Index <= n.commitIndex {
			reply.Term = n.currentTerm
			return reply
		}
	}

	// Backup current log.
	oldLogCopy := make([]LogEntry, len(n.log))

	for i, entry := range n.log {
		oldLogCopy[i] = entry
		oldLogCopy[i].Command = append([]byte(nil), entry.Command...)
	}

	// Apply incoming entries.
	for i, entry := range args.Entries {
		position := n.findLogEntry(entry.Index)

		if position == -1 {
			for _, remaining := range args.Entries[i:] {
				copied := remaining
				copied.Command = append([]byte(nil), remaining.Command...)
				n.log = append(n.log, copied)
			}
			break
		}

		if n.log[position].Term == entry.Term {
			continue
		}

		// Replace conflicting uncommitted suffix.
		n.log = n.log[:position]

		for _, remaining := range args.Entries[i:] {
			copied := remaining
			copied.Command = append([]byte(nil), remaining.Command...)
			n.log = append(n.log, copied)
		}
		break
	}

	// Detect log changes.
	logChanged := len(n.log) != len(oldLogCopy)

	if !logChanged {
		for i := range n.log {
			if n.log[i].Index != oldLogCopy[i].Index ||
				n.log[i].Term != oldLogCopy[i].Term {
				logChanged = true
				break
			}
		}
	}

	// Persist log before acknowledging replication.
	if logChanged {
		if err := n.persistLocked(); err != nil {
			n.log = oldLogCopy
			reply.Term = n.currentTerm
			return reply
		}
	}

	// Advance commit index when necessary.
	if args.LeaderCommit > n.commitIndex {
		lastIndex := n.lastLogIndexLocked()

		if args.LeaderCommit < lastIndex {
			n.commitIndex = args.LeaderCommit
		} else {
			n.commitIndex = lastIndex
		}
	}

	// Always retry pending committed entries.
	// Application failure does not mean log replication failed.
	_ = n.applyCommittedEntriesLocked()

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

	// Handle a higher term first.
	if args.Term > n.currentTerm {
		oldTerm := n.currentTerm
		oldVotedFor := n.votedFor
		oldState := n.state
		oldLeaderID := n.leaderID
		oldVotesReceived := make(map[string]bool, len(n.votesReceived))

		for voterID, voted := range n.votesReceived {
			oldVotesReceived[voterID] = voted
		}

		n.currentTerm = args.Term
		n.votedFor = ""
		n.state = Follower
		n.votesReceived = make(map[string]bool)

		if err := n.persistLocked(); err != nil {
			n.currentTerm = oldTerm
			n.votedFor = oldVotedFor
			n.state = oldState
			n.leaderID = oldLeaderID
			n.votesReceived = oldVotesReceived

			reply.Term = n.currentTerm
			return reply
		}

		n.stopHeartbeatLocked()
		n.leaderID = ""
	}

	// Compare candidate's log with our own log.
	var lastLogIndex uint64
	var lastLogTerm uint64

	if len(n.log) > 0 {
		lastEntry := n.log[len(n.log)-1]
		lastLogIndex = lastEntry.Index
		lastLogTerm = lastEntry.Term
	}

	candidateLogIsUpToDate :=
		args.LastLogTerm > lastLogTerm ||
			(args.LastLogTerm == lastLogTerm &&
				args.LastLogIndex >= lastLogIndex)

	if !candidateLogIsUpToDate {
		reply.Term = n.currentTerm
		return reply
	}

	if n.votedFor == "" || n.votedFor == args.CandidateID {
		previousVote := n.votedFor
		n.votedFor = args.CandidateID

		if err := n.persistLocked(); err != nil {
			n.votedFor = previousVote
			reply.Term = n.currentTerm
			return reply
		}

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
		// Backup previous state.
		oldTerm := n.currentTerm
		oldVote := n.votedFor
		oldState := n.state
		oldLeaderID := n.leaderID

		oldVotesReceived := make(map[string]bool, len(n.votesReceived))
		for id, voted := range n.votesReceived {
			oldVotesReceived[id] = voted
		}

		// Update to the higher term.
		n.currentTerm = term
		n.state = Follower
		n.votedFor = ""
		n.votesReceived = make(map[string]bool)

		// Persist before accepting the new term.
		if err := n.persistLocked(); err != nil {
			// Restore previous in-memory state.
			n.currentTerm = oldTerm
			n.votedFor = oldVote
			n.state = oldState
			n.leaderID = oldLeaderID
			n.votesReceived = oldVotesReceived

			// Restore the appropriate background activity.
			if oldState == Leader {
				n.startHeartbeatLocked()
			} else {
				n.enableElectionTimerLocked()
			}

			return false
		}

		// Higher term successfully persisted.
		n.leaderID = ""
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
		n.becomeLeaderLocked()
		return true
	}

	return false
}

func (n *Node) GetState() State {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.state
}

// GetLeaderID returns the best-known leader ID for the current term.
// It returns an empty string when this node does not know the leader.
func (n *Node) GetLeaderID() string {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.leaderID
}

// GetID returns this Raft node's unique ID.
func (n *Node) GetID() string {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.id
}
