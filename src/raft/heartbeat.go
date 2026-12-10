package raft

import "time"

const heartbeatDelay = 150

func (rf *Raft) heartbeatWorker() {
	for {
		time.Sleep(time.Duration(heartbeatDelay) * time.Millisecond)

		rf.mu.Lock()

		if rf.killed() {
			rf.mu.Unlock()
			break
		}

		if !rf.isLeader {
			rf.mu.Unlock()
			continue
		}

		rf.mu.Unlock()

		go rf.broadcastHeartbeat()
	}
}

func (rf *Raft) broadcastHeartbeat() {
	rf.mu.Lock()
	args := AppendEntriesArgs{}
	args.LeaderTerm = rf.currentTerm
	args.LeaderId = rf.me
	rf.mu.Unlock()

	for server := range rf.peers {
		if server == rf.me {
			continue
		}

		go rf.sendHeartbeat(server, &args)
	}

}

func (rf *Raft) sendHeartbeat(server int, args *AppendEntriesArgs) {
	reply := AppendEntriesReply{}

	var succeeded bool
	for i := 0; i < 10; i++ {
		succeeded = rf.sendAppendEntries(server, args, &reply)
		if succeeded {
			break
		}
	}
	if succeeded == false {
		return
	}

	rf.mu.Lock()
	if reply.Term > rf.currentTerm {
		rf.isLeader = false
		rf.setNewTerm(reply.Term)
	}
	rf.mu.Unlock()
}
