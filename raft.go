package main

import (
	"context"
	"log"
	"math/rand"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"raft/pb"
)

// Timings are slower than in a real system so the output is easy to follow.
const (
	heartbeatInterval  = 500 * time.Millisecond
	minElectionTimeout = 1500 * time.Millisecond // actual timeout is random in [min, 2*min)
	rpcTimeout         = 500 * time.Millisecond
)

type State int

const (
	Follower State = iota
	Candidate
	Leader
)

// Node is one Raft server.
type Node struct {
	pb.UnimplementedRaftServer

	mu sync.Mutex // protects all the fields below

	id    int64
	peers map[int64]pb.RaftClient // the other nodes

	// Persistent state: saved to disk before it is used (see storage.go).
	currentTerm int64
	votedFor    int64          // 0 means "nobody"
	log         []*pb.LogEntry // log[0] is a dummy, real entries start at index 1

	// Volatile state.
	state       State
	leaderID    int64
	commitIndex int64
	lastApplied int64

	// Volatile state used only by the leader.
	nextIndex  map[int64]int64 // next entry to send to each peer
	matchIndex map[int64]int64 // highest entry known to be stored on each peer

	resetTimer chan struct{}        // restarts the election timeout
	waiters    map[int64]chan int64 // log index -> client waiting for it to be applied
}

func NewNode(id int64) *Node {
	n := &Node{
		id:         id,
		peers:      make(map[int64]pb.RaftClient),
		log:        []*pb.LogEntry{{Term: 0}},
		resetTimer: make(chan struct{}, 1),
		waiters:    make(map[int64]chan int64),
	}
	n.load()

	// Reconnect quickly to a node that comes back after a crash.
	retry := backoff.DefaultConfig
	retry.BaseDelay = 100 * time.Millisecond
	retry.MaxDelay = heartbeatInterval

	for peerID, address := range addresses {
		if peerID == id {
			continue
		}
		// This does not connect yet: gRPC connects on the first call.
		conn, err := grpc.NewClient(address,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithConnectParams(grpc.ConnectParams{Backoff: retry, MinConnectTimeout: rpcTimeout}))
		if err != nil {
			log.Fatal(err)
		}
		n.peers[peerID] = pb.NewRaftClient(conn)
	}
	return n
}

// ---------------------------------------------------------------------------
// Leader election
// ---------------------------------------------------------------------------

// electionLoop starts an election if nothing resets the timer in time.
func (n *Node) electionLoop() {
	for {
		timeout := minElectionTimeout + time.Duration(rand.Int63n(int64(minElectionTimeout)))
		select {
		case <-n.resetTimer: // heard from the leader or voted: wait again
		case <-time.After(timeout):
			n.startElection()
		}
	}
}

func (n *Node) startElection() {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.state == Leader {
		return
	}
	n.state = Candidate
	n.currentTerm++
	n.votedFor = n.id
	n.leaderID = 0
	n.save()
	n.logf("election timeout, becoming CANDIDATE")

	request := &pb.RequestVoteRequest{
		Term:         n.currentTerm,
		CandidateId:  n.id,
		LastLogIndex: n.lastIndex(),
		LastLogTerm:  n.log[n.lastIndex()].Term,
	}
	votes := 1 // our own

	// Ask all peers in parallel.
	for _, peer := range n.peers {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
			defer cancel()
			reply, err := peer.RequestVote(ctx, request)
			if err != nil {
				return // peer is down or unreachable
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			if reply.Term > n.currentTerm {
				n.becomeFollower(reply.Term)
				return
			}
			// Ignore replies that arrive after this election is over.
			if n.state != Candidate || n.currentTerm != request.Term || !reply.VoteGranted {
				return
			}
			votes++
			if isMajority(votes) {
				n.becomeLeader()
			}
		}()
	}
}

// RequestVote handles a vote request from a candidate.
func (n *Node) RequestVote(_ context.Context, req *pb.RequestVoteRequest) (*pb.RequestVoteReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if req.Term > n.currentTerm {
		n.becomeFollower(req.Term)
	}

	// Election restriction: only vote for a candidate whose log is at least
	// as up to date as ours, so a new leader has every committed entry.
	myLastTerm := n.log[n.lastIndex()].Term
	upToDate := req.LastLogTerm > myLastTerm ||
		(req.LastLogTerm == myLastTerm && req.LastLogIndex >= n.lastIndex())

	// At most one vote per term.
	granted := req.Term == n.currentTerm &&
		(n.votedFor == 0 || n.votedFor == req.CandidateId) &&
		upToDate

	if granted {
		n.votedFor = req.CandidateId
		n.save()
		n.resetElectionTimer()
		n.logf("voted for node %d", req.CandidateId)
	}
	return &pb.RequestVoteReply{Term: n.currentTerm, VoteGranted: granted}, nil
}

// The following functions must be called with n.mu locked.

func (n *Node) becomeFollower(term int64) {
	if n.state == Leader {
		n.resetElectionTimer()
	}
	n.state = Follower
	n.currentTerm = term
	n.votedFor = 0
	n.leaderID = 0
	n.save()
	n.logf("saw a newer term, becoming FOLLOWER")
}

func (n *Node) becomeLeader() {
	n.state = Leader
	n.leaderID = n.id
	n.nextIndex = make(map[int64]int64)
	n.matchIndex = make(map[int64]int64)
	for peerID := range n.peers {
		n.nextIndex[peerID] = n.lastIndex() + 1
		n.matchIndex[peerID] = 0
	}
	n.logf("won the election, becoming LEADER")

	// An empty entry of the new term lets the leader commit older entries.
	n.appendToLog("")

	go n.heartbeatLoop(n.currentTerm)
}

func (n *Node) resetElectionTimer() {
	select {
	case n.resetTimer <- struct{}{}:
	default: // a reset is already pending
	}
}

// ---------------------------------------------------------------------------
// Log replication
// ---------------------------------------------------------------------------

// heartbeatLoop runs while this node is the leader of the given term.
func (n *Node) heartbeatLoop(term int64) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	for {
		n.mu.Lock()
		if n.state != Leader || n.currentTerm != term {
			n.mu.Unlock()
			return
		}
		n.replicate()
		n.mu.Unlock()

		<-ticker.C
	}
}

// replicate sends AppendEntries to all peers. Must be called with n.mu locked.
func (n *Node) replicate() {
	for peerID := range n.peers {
		n.replicateTo(peerID)
	}
}

// replicateTo sends one peer the entries it is missing (none = heartbeat).
// Must be called with n.mu locked.
func (n *Node) replicateTo(peerID int64) {
	next := n.nextIndex[peerID]
	request := &pb.AppendEntriesRequest{
		Term:         n.currentTerm,
		LeaderId:     n.id,
		PrevLogIndex: next - 1,
		PrevLogTerm:  n.log[next-1].Term,
		Entries:      append([]*pb.LogEntry(nil), n.log[next:]...), // a copy
		LeaderCommit: n.commitIndex,
	}
	go n.sendAppendEntries(peerID, request)
}

func (n *Node) sendAppendEntries(peerID int64, request *pb.AppendEntriesRequest) {
	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	defer cancel()
	reply, err := n.peers[peerID].AppendEntries(ctx, request)
	if err != nil {
		return // retried at the next heartbeat
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if reply.Term > n.currentTerm {
		n.becomeFollower(reply.Term)
		return
	}
	if n.state != Leader || n.currentTerm != request.Term {
		return // old reply
	}
	if !reply.Success {
		// The peer's log does not match: retry starting one entry earlier.
		n.nextIndex[peerID] = request.PrevLogIndex
		n.replicateTo(peerID)
		return
	}
	match := request.PrevLogIndex + int64(len(request.Entries))
	n.matchIndex[peerID] = max(n.matchIndex[peerID], match)
	n.nextIndex[peerID] = n.matchIndex[peerID] + 1
	n.advanceCommitIndex()
}

// AppendEntries handles entries and heartbeats from the leader.
func (n *Node) AppendEntries(_ context.Context, req *pb.AppendEntriesRequest) (*pb.AppendEntriesReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if req.Term < n.currentTerm {
		return &pb.AppendEntriesReply{Term: n.currentTerm, Success: false}, nil
	}
	if req.Term > n.currentTerm {
		n.becomeFollower(req.Term)
	}
	// There is a valid leader for this term.
	n.state = Follower
	if n.leaderID != req.LeaderId {
		n.leaderID = req.LeaderId
		n.logf("following leader node %d", req.LeaderId)
	}
	n.resetElectionTimer()

	// Consistency check: we must already have the entry before the new ones.
	if req.PrevLogIndex > n.lastIndex() || n.log[req.PrevLogIndex].Term != req.PrevLogTerm {
		return &pb.AppendEntriesReply{Term: n.currentTerm, Success: false}, nil
	}

	// Skip the entries we already have. At the first missing or conflicting
	// one, drop the rest of our log and take the leader's entries.
	for i, entry := range req.Entries {
		index := req.PrevLogIndex + 1 + int64(i)
		if index > n.lastIndex() || n.log[index].Term != entry.Term {
			n.log = append(n.log[:index], req.Entries[i:]...)
			n.save()
			break
		}
	}

	lastNewIndex := req.PrevLogIndex + int64(len(req.Entries))
	if commit := min(req.LeaderCommit, lastNewIndex); commit > n.commitIndex {
		n.commitIndex = commit
		n.applyCommitted()
	}
	return &pb.AppendEntriesReply{Term: n.currentTerm, Success: true}, nil
}

// advanceCommitIndex commits the newest entry stored on a majority of nodes.
// Only entries of the current term are counted; older entries are committed
// together with them. Must be called with n.mu locked.
func (n *Node) advanceCommitIndex() {
	for index := n.lastIndex(); index > n.commitIndex && n.log[index].Term == n.currentTerm; index-- {
		copies := 1 // the leader
		for _, match := range n.matchIndex {
			if match >= index {
				copies++
			}
		}
		if isMajority(copies) {
			n.commitIndex = index
			n.applyCommitted()
			return
		}
	}
}

// applyCommitted applies committed entries, in order, to the state machine.
// Here the "state machine" just prints them. Must be called with n.mu locked.
func (n *Node) applyCommitted() {
	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		entry := n.log[n.lastApplied]
		if entry.Command != "" {
			n.logf("APPLY index=%d command=%q", n.lastApplied, entry.Command)
		}
		if waiter, ok := n.waiters[n.lastApplied]; ok {
			waiter <- entry.Term // never blocks: the channel has room for one
			delete(n.waiters, n.lastApplied)
		}
	}
}

// ---------------------------------------------------------------------------
// Client requests
// ---------------------------------------------------------------------------

// Submit adds a client command to the log. Only the leader accepts it, and it
// answers only after the command has been committed.
func (n *Node) Submit(ctx context.Context, req *pb.SubmitRequest) (*pb.SubmitReply, error) {
	n.mu.Lock()
	if n.state != Leader {
		defer n.mu.Unlock()
		return &pb.SubmitReply{Success: false, LeaderId: n.leaderID}, nil
	}
	term := n.currentTerm
	index := n.appendToLog(req.Command)
	applied := make(chan int64, 1)
	n.waiters[index] = applied
	n.replicate() // do not wait for the next heartbeat
	n.mu.Unlock()

	select {
	case appliedTerm := <-applied:
		// A different term means another leader overwrote our entry.
		return &pb.SubmitReply{Success: appliedTerm == term, Index: index}, nil
	case <-ctx.Done(): // e.g. there is no majority
		return nil, status.FromContextError(ctx.Err()).Err()
	}
}

// appendToLog adds an entry of the current term. Must be called with n.mu locked.
func (n *Node) appendToLog(command string) int64 {
	n.log = append(n.log, &pb.LogEntry{Term: n.currentTerm, Command: command})
	n.save()
	return n.lastIndex()
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func (n *Node) lastIndex() int64 {
	return int64(len(n.log) - 1)
}

func isMajority(count int) bool {
	return count > len(addresses)/2
}

// logf prints a message with the node id and term. Call with n.mu locked.
func (n *Node) logf(format string, args ...any) {
	log.Printf("[node %d | term %d] "+format, append([]any{n.id, n.currentTerm}, args...)...)
}
