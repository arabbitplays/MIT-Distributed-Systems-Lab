package raft

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

const (
	minElectionTimeout = 600
	maxElectionTimeout = 1200

	electionStartCheckDelay = 100
)

type ElectionState struct {
	mu    sync.Mutex
	args  *RequestVoteArgs
	votes int
}

func (rf *Raft) electionCheckWorker() {
	for !rf.killed() {
		time.Sleep(time.Duration(electionStartCheckDelay) * time.Millisecond)

		rf.mu.Lock()
		if !rf.isLeader && rf.electionTimeout.Before(time.Now()) {
			rf.electionTimeout = getNewElectionTimeout()
			go rf.runElection()
		}
		rf.mu.Unlock()
	}
}

func (rf *Raft) runElection() {
	rf.mu.Lock()
	rf.convertToCandidate()
	args := rf.setupElectionArgs()

	DPrintf("Raft %d runs election of term %d\n", args.CandidateId, args.CandidateTerm)

	votes := 1
	var done atomic.Bool
	rf.mu.Unlock()

	var wg sync.WaitGroup
	for server := range rf.peers {
		if server == rf.me {
			continue
		}

		wg.Add(1)

		go func(server int) {
			defer wg.Done()

			reply := RequestVoteReply{}
			for !done.Load() && !rf.sendRequestVote(server, args, &reply) {
			}

			if done.Load() {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			if reply.Term > rf.currentTerm {
				rf.convertToFollower(reply.Term)
				done.Store(true)
			} else if rf.isLeader || args.CandidateTerm != rf.currentTerm {
				done.Store(true)
			} else if reply.VoteGranted {
				votes++
				if votes >= rf.majority() {
					DPrintf("Raft %d won election of term %d\n", rf.me, rf.currentTerm)
					rf.convertToLeader()
					rf.broadcastInitialHeartbeat()
					done.Store(true)
				}
			}
		}(server)
	}

	wg.Wait()
}

func (rf *Raft) setupElectionArgs() *RequestVoteArgs {
	args := &RequestVoteArgs{}
	args.CandidateTerm = rf.currentTerm
	args.CandidateId = rf.me
	args.LastLogIndex, args.LastLogTerm = rf.log.lastEntryInfo()

	return args
}

func getNewElectionTimeout() time.Time {
	delay := rand.IntN(maxElectionTimeout-minElectionTimeout+1) + minElectionTimeout
	now := time.Now()
	return now.Add(time.Duration(delay) * time.Millisecond)
}
