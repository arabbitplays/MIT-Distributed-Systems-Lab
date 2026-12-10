package raft

type LogEntry struct {
	term    int
	command interface{}
}

type Log struct {
	entries []*LogEntry
}

func (log *Log) lastEntryInfo() (int, int) {
	if len(log.entries) == 0 {
		return 0, 0
	}

	lastEntry := log.entries[len(log.entries)-1]
	return len(log.entries), lastEntry.term
}

func (log *Log) getEntryAt(index int) *LogEntry {
	return log.entries[index-1]
}
