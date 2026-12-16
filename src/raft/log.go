package raft

import (
	outlog "log"
)

type LogEntry struct {
	Term    int
	Command interface{}
}

type Log struct {
	entries []*LogEntry
}

func (log *Log) lastEntryInfo() (int, int) {
	return log.getEntryInfo(len(log.entries))
}

func (log *Log) getEntryInfo(index int) (int, int) {
	if index <= 0 {
		return 0, 0
	}

	entry := log.entries[index-1]
	return index, entry.Term
}

func (log *Log) getEntryAt(index int) *LogEntry {
	if index < 1 || index > len(log.entries) {
		return nil
	}
	return log.entries[index-1]
}

func (log *Log) setEntryAt(index int, entry *LogEntry) {
	trueIndex := index - 1

	if trueIndex < 0 || trueIndex > len(log.entries) {
		outlog.Panicf("Invalid index %d for log length %d", index, len(log.entries))
	}

	if trueIndex == len(log.entries) {
		log.entries = append(log.entries, entry)
	} else {
		log.entries[trueIndex] = entry
	}
}

// appends all entries to the log behind the given index
// if one entry conflicts with an existing one, then and only then all following entries are deleted
func (log *Log) setEntriesAfter(index int, entries []LogEntry) {
	nextIndex := index
	for _, entry := range entries {
		nextIndex++
		if log.contains(nextIndex, entry.Term) {
			continue
		}

		log.setEntryAt(nextIndex, &entry)
		// purge only if a conflict exists
		log.entries = log.entries[:min(nextIndex, len(log.entries))]

	}
}

func (log *Log) contains(index int, term int) bool {
	if index == 0 {
		return true
	}

	trueIndex := index - 1
	if trueIndex < 0 || trueIndex >= len(log.entries) {
		return false
	}

	entry := log.entries[trueIndex]
	return entry.Term == term
}

func (log *Log) findFirstIndexOfTerm(term int) int {
	for i, entry := range log.entries {
		if entry.Term == term {
			return i + 1
		}
	}
	outlog.Panicf("No entry of the given term %d found in log", term)
	return 0
}

func (log *Log) append(command interface{}, term int) int {
	entry := LogEntry{term, command}
	log.entries = append(log.entries, &entry)
	return len(log.entries)
}
