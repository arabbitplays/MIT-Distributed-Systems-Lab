package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

import (
	"os"
	"strconv"
)

type InitArgs struct {
}

type InitReply struct {
	NMap     int
	NReduce  int
	WorkerID int
}

type GetMapTaskArgs struct {
}

type GetMapTaskReply struct {
	Ok     bool
	Finish bool
	Input  string
	TaskID int
}

type FinishMapTaskArgs struct {
	TaskID int
}

type FinishMapTaskReply struct {
}

type GetReduceTaskArgs struct {
}

type GetReduceTaskReply struct {
	Ok     bool
	Finish bool
	TaskID int
}

type FinishReduceTaskArgs struct {
	TaskID int
}

type FinishReduceTaskReply struct {
}

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the master.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func masterSock() string {
	s := "/var/tmp/824-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
