package raft

type AppendEntriesArgs struct {
	LeaderTerm        int
	LeaderId          int
	LeaderCommitIndex int

	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
}

type AppendEntriesReply struct {
	Term                  int
	FirstConflictingIndex int
	Success               bool
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.handleIncomingRequest(args.LeaderTerm) == false {
		reply.Success = false
		reply.Term = rf.currentTerm
		return
	}

	// reset only when receiving from the current leader
	rf.electionTimeout = getNewElectionTimeout()

	reply.Term = rf.currentTerm

	if !rf.log.contains(args.PrevLogIndex, args.PrevLogTerm) {
		DPrintf("Raft %d found inconsistency with %d\n", rf.me, args.LeaderId)

		conflictingEntry := rf.log.getEntryAt(args.PrevLogIndex)
		if conflictingEntry != nil {
			firstIndexOfConflictingTerm := rf.log.findFirstIndexOfTerm(conflictingEntry.Term)
			reply.FirstConflictingIndex = firstIndexOfConflictingTerm
		} else {
			lastLogIndex, _ := rf.log.lastEntryInfo()
			reply.FirstConflictingIndex = lastLogIndex + 1
		}

		reply.Success = false
		return
	}

	DPrintf("Raft %d got %d entries from %d\n", rf.me, len(args.Entries), args.LeaderId)
	rf.log.setEntriesAfter(args.PrevLogIndex, args.Entries)

	if args.LeaderCommitIndex > rf.commitIndex {
		lastLogIndex, _ := rf.log.lastEntryInfo()
		newCommitIndex := min(args.LeaderCommitIndex, lastLogIndex)
		rf.commitUntil(newCommitIndex)
	}

	reply.Success = true
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}
