package raft

import "time"

const updateFollowerDelay = 150

func (rf *Raft) broadcastInitialHeartbeat() {
	for server := range rf.peers {
		if server == rf.me {
			continue
		}

		go rf.updateFollower(server)
	}

}

func (rf *Raft) updateFollowerWorker(followerID int) {
	for !rf.killed() {
		time.Sleep(time.Duration(updateFollowerDelay) * time.Millisecond)
		rf.updateFollower(followerID)
	}
}

func (rf *Raft) updateFollower(followerID int) {
	args := rf.setupAppendEntriesArgs(followerID)

	if args == nil {
		return
	}

	reply := AppendEntriesReply{}
	var succeeded bool
	for range 10 {
		succeeded = rf.sendAppendEntries(followerID, args, &reply)
		if succeeded {
			break
		}
	}
	if succeeded == false {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()

	if !rf.isLeader || args.LeaderTerm != rf.currentTerm {
		return
	}

	if reply.Term > rf.currentTerm {
		rf.convertToFollower(reply.Term)
		return
	}

	if reply.Success {
		rf.nextIndex[followerID] = args.PrevLogIndex + len(args.Entries) + 1
		rf.matchIndex[followerID] = args.PrevLogIndex + len(args.Entries)
		rf.commitReplicatedEntries(args.LeaderTerm)
	} else {
		// this is not exactly the optimization from the paper, but a halfway solution
		// sending only the conflicting first index (not the conflicting term as well)
		// causes the leader possibly send more entries then needed, but it simlifies the logic
		rf.nextIndex[followerID] = max(reply.FirstConflictingIndex, 1)
		// this is the unoptimized version, stepping back only one entry at a time
		// rf.nextIndex[followerID] = max(rf.nextIndex[followerID]-1, 1)
	}
}

func (rf *Raft) setupAppendEntriesArgs(followerID int) *AppendEntriesArgs {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if !rf.isLeader {
		return nil
	}

	nextIndex := rf.nextIndex[followerID]
	lastLogIndex, _ := rf.log.lastEntryInfo()

	args := AppendEntriesArgs{}
	args.LeaderTerm = rf.currentTerm
	args.LeaderId = rf.me
	args.LeaderCommitIndex = rf.commitIndex
	args.PrevLogIndex, args.PrevLogTerm = rf.log.getEntryInfo(nextIndex - 1)
	for i := nextIndex; i <= lastLogIndex; i++ {
		entry := rf.log.getEntryAt(i)
		args.Entries = append(args.Entries, *entry)
	}

	return &args
}

func (rf *Raft) commitReplicatedEntries(term int) {
	lastLogIndex, _ := rf.log.lastEntryInfo()
	newCommitIndex := rf.commitIndex
	for i := rf.commitIndex + 1; i <= lastLogIndex; i++ {
		entry := rf.log.getEntryAt(i)
		if entry.Term != term {
			continue
		}

		replications := 1
		for _, highestMatchedIndex := range rf.matchIndex {
			if highestMatchedIndex >= i {
				replications++
			}
		}

		if replications >= rf.majority() {
			newCommitIndex = i
		} else {
			break
		}
	}

	rf.commitUntil(newCommitIndex)
}
