package raft

import (
	"math/rand/v2"
	"sync"
	"time"
)

const (
	minElectionTimeout = 600
	maxElectionTimeout = 1200

	voteCheckDelay          = 100
	electionStartCheckDelay = 100
)

type ElectionState struct {
	mu    sync.Mutex
	args  *RequestVoteArgs
	votes int
}

func (rf *Raft) electionCheckWorker() {
	for {
		time.Sleep(time.Duration(electionStartCheckDelay) * time.Millisecond)

		rf.mu.Lock()

		if rf.killed() {
			rf.mu.Unlock()
			break
		}

		if !rf.isLeader && rf.electionTimeout.Before(time.Now()) {
			rf.electionTimeout = getNewElectionTimeout()
			go rf.runElection()
		}
		rf.mu.Unlock()
	}
}

func (rf *Raft) runElection() {
	state := ElectionState{}
	state.args = &RequestVoteArgs{}

	rf.mu.Lock()
	state.mu.Lock()

	rf.currentTerm = rf.currentTerm + 1

	DPrintf("Raft %d runs election of term %d\n", rf.me, rf.currentTerm)

	state.args.CandidateTerm = rf.currentTerm
	state.args.CandidateId = rf.me

	state.args.LastLogIndex, state.args.LastLogTerm = rf.log.lastEntryInfo()

	rf.votedFor = rf.me
	state.votes = 1

	state.mu.Unlock()
	rf.mu.Unlock()

	for server := range rf.peers {
		if server == rf.me {
			continue
		}
		go rf.handleRequestVote(server, &state)
	}

	for {
		time.Sleep(time.Duration(voteCheckDelay) * time.Millisecond)

		rf.mu.Lock()
		state.mu.Lock()

		var stop = false
		if rf.currentTerm == state.args.CandidateTerm && state.votes >= rf.majority() {
			rf.isLeader = true

			DPrintf("Raft %d won election of term %d\n", rf.me, rf.currentTerm)
			stop = true
		}

		if rf.currentTerm > state.args.CandidateTerm {
			stop = true
		}

		state.mu.Unlock()
		rf.mu.Unlock()

		if stop {
			break
		}
	}
}

func (rf *Raft) handleRequestVote(server int, state *ElectionState) {
	reply := RequestVoteReply{}
	var succeeded bool
	for i := 0; i < 10; i++ {
		succeeded = rf.sendRequestVote(server, state.args, &reply)
		if succeeded {
			break
		}
	}
	if succeeded == false {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	state.mu.Lock()
	defer state.mu.Unlock()

	if reply.Term > rf.currentTerm {
		rf.setNewTerm(reply.Term)
	}

	if state.args.CandidateTerm == rf.currentTerm && reply.VoteGranted {
		state.votes++
	}
}

func getNewElectionTimeout() time.Time {
	delay := rand.IntN(maxElectionTimeout-minElectionTimeout+1) + minElectionTimeout
	now := time.Now()
	return now.Add(time.Duration(delay) * time.Millisecond)
}
