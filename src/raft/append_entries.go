package raft

type AppendEntriesArgs struct {
	LeaderTerm int
	LeaderId   int

	LastLogIndex int
	LastLogTerm  int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.handleIncomingRequest(args.LeaderTerm) == false {
		reply.Success = false
		reply.Term = rf.currentTerm
		return
	}

	DPrintf("Raft %d got heartbeat from %d\n", rf.me, args.LeaderId)

	reply.Term = rf.currentTerm
	reply.Success = true
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}
