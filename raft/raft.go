package raft

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os"
	"sync"
	"time"
)

// Key Flow
// Node starts as FOLLOWER
// If election timeout fires → startElection() (not in this file) → CANDIDATE
// If a candidate gets majority votes → becomeLeader() → LEADER (starts heartbeats)
// If hears higher term → becomeFollower() → FOLLOWER (stops heartbeats)
// If follower hears from leader → reset election timer(no election)

var Logger = log.New(os.Stdout, "raft: ", log.LstdFlags|log.Lmicroseconds)

type LogEntry struct {
	Term    int
	Command string
	Index   int
}

const dataDir = "./raft-data/"

type RaftNode struct {
	mu               sync.Mutex
	Id               string
	state            string
	heartbeatTimeout int
	electionTimeout  int
	electionTimer    *time.Timer
	votesReceived    int
	peers            []string
	heartbeatStop    chan struct{}
	leaderId         string // tracks the current leader's ID (port), learned from AppendEntries

	nextIndex  map[string]int // this is a map of peer ID to the next log index to send to that peer - starts at 1 (1-indexed)
	matchIndex map[string]int // this is a map of peer ID to the highest log index known to be replicated on that peer - starts at 0 (no entries matched initially)

	commitIndex int // index of highest log entry known to be committed
	lastApplied int // index of highest log entry applied to state machine

	// callback for state machine integration - called when entries are applied
	OnApply func(command string) string

	// persistent states
	currentTerm int
	votedFor    string
	logs        []LogEntry
}

func (node *RaftNode) persist() error {
	data := struct {
		CurrentTerm int        `json:"currentTerm"`
		VotedFor    string     `json:"votedFor"`
		Logs        []LogEntry `json:"logs"`
		LastApplied int        `json:"lastApplied"`
	}{
		CurrentTerm: node.currentTerm,
		VotedFor:    node.votedFor,
		Logs:        node.logs,
		LastApplied: node.lastApplied,
	}

	tmpPath := dataDir + "raft-" + node.Id + ".json.tmp"
	finalPath := dataDir + "raft-" + node.Id + ".json"

	f, err := os.OpenFile(tmpPath, os.O_TRUNC|os.O_CREATE|os.O_WRONLY, 0666)
	if err != nil {
		return fmt.Errorf("persist: open temp file: %w", err)
	}

	if err := json.NewEncoder(f).Encode(data); err != nil {
		f.Close()
		return fmt.Errorf("persist: encode json: %w", err)
	}

	if err := f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("persist: sync file: %w", err)
	}
	f.Close()

	if err := os.Rename(tmpPath, finalPath); err != nil {
		return fmt.Errorf("persist: rename file: %w", err)
	}
	return nil
}
func (node *RaftNode) readPersist() {
	f, err := os.Open(dataDir + "raft-" + node.Id + ".json")
	if err != nil {
		if os.IsNotExist(err) {
			return // first boot, no persisted state yet
		}
		Logger.Fatal("Failed to open persistence file")
	}

	defer f.Close()

	var data struct {
		CurrentTerm int        `json:"currentTerm"`
		VotedFor    string     `json:"votedFor"`
		Logs        []LogEntry `json:"logs"`
		LastApplied int        `json:"lastApplied"`
	}

	if err := json.NewDecoder(f).Decode(&data); err != nil {
		Logger.Fatal("Failed to decode persisted state:", err)
	}

	node.currentTerm = data.CurrentTerm
	node.votedFor = data.VotedFor
	node.logs = data.Logs
	node.lastApplied = data.LastApplied
	node.commitIndex = data.LastApplied
}

func NewRaftNode(id string, peers []string) *RaftNode {

	nextIndex := make(map[string]int)
	matchIndex := make(map[string]int)
	initialElectionTimeout := rand.Intn(ELECTION_TIMEOUT) + 150
	os.MkdirAll(dataDir, 0755)

	for _, peer := range peers {
		nextIndex[peer] = 1  // log indices start at 1 (1-indexed)
		matchIndex[peer] = 0 // no entries matched initially
	}
	node := &RaftNode{
		Id:               id,
		state:            FOLLOWER,
		currentTerm:      0,
		votedFor:         "",
		heartbeatTimeout: HEARTBEAT_TIMEOUT,
		electionTimeout:  initialElectionTimeout,
		electionTimer:    time.NewTimer(time.Duration(initialElectionTimeout) * time.Millisecond),
		votesReceived:    0,
		peers:            peers,
		nextIndex:        nextIndex,
		matchIndex:       matchIndex,
		logs:             []LogEntry{},
		commitIndex:      0,
		lastApplied:      0,
	}
	node.readPersist()
	return node
}

// when received an RPC with higher term
// when leader discovers a higher term in a response to its heartbeat or append entries RPC
func (node *RaftNode) becomeFollower(term int) error {
	oldState := node.state
	node.state = FOLLOWER
	node.votesReceived = 0
	node.votedFor = ""
	node.currentTerm = term

	if err := node.persist(); err != nil {
		return fmt.Errorf("becomeFollower: %w", err)
	}

	// Stop heartbeat if was leader
	if node.heartbeatStop != nil {
		close(node.heartbeatStop)
		node.heartbeatStop = nil
		Logger.Println("Node", node.Id, "stopped heartbeat loop")
	}

	node.resetElectionTimer()
	Logger.Println("Node", node.Id, "converting to follower from", oldState, "for term", term)
	return nil
}

// converts node to leader after winning an election by receiving votes from a majority of peers
func (node *RaftNode) becomeLeader() {
	if node.state == LEADER {
		Logger.Println("Node", node.Id, "already leader for term", node.currentTerm)
		return
	}

	node.state = LEADER
	node.leaderId = node.Id
	node.stopElectionTimer()

	// initialize nextIndex and matchIndex for each peer
	for _, peer := range node.peers {
		node.nextIndex[peer] = len(node.logs) + 1 // next log index to send
		node.matchIndex[peer] = 0                 // no entries matched initially
		Logger.Println("Node", node.Id, "initialized nextIndex[", peer, "] =", node.nextIndex[peer])
	}
	node.heartbeatStop = make(chan struct{})
	go node.startHeartbeat(node.heartbeatStop)
	Logger.Println("Node", node.Id, "became LEADER for term", node.currentTerm, "- started heartbeat loop")
}
