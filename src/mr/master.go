package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
)

type MapTask struct {
	taskID int
	input  string
}

func (task *MapTask) ID() int {
	return task.taskID
}

type ReduceTask struct {
	taskID int
}

func (task *ReduceTask) ID() int {
	return task.taskID
}

type Master struct {
	nMap         int
	nReduce      int
	nextWorkerID int

	mapTasks    *TaskContainer[*MapTask]
	reduceTasks *TaskContainer[*ReduceTask]
}

func (m *Master) Init(args *InitArgs, reply *InitReply) error {
	reply.NMap = m.nMap
	reply.NReduce = m.nReduce
	reply.WorkerID = m.nextWorkerID
	m.nextWorkerID++
	return nil
}

func (m *Master) GetMapTask(args *GetMapTaskArgs, reply *GetMapTaskReply) error {
	if m.mapTasks.Done() {
		reply.Finish = true
		return nil
	}

	task, ok := m.mapTasks.Pop()
	reply.Ok = ok
	if !ok {
		return nil
	}
	reply.TaskID = task.ID()
	reply.Input = task.input
	return nil
}

func (m *Master) FinishMapTask(args *FinishMapTaskArgs, reply *FinishMapTaskReply) error {
	m.mapTasks.Confirm(args.TaskID)
	return nil
}

func (m *Master) GetReduceTask(args *GetReduceTaskArgs, reply *GetReduceTaskReply) error {
	if m.reduceTasks.Done() {
		reply.Finish = true
		return nil
	}

	task, ok := m.reduceTasks.Pop()
	reply.Ok = ok
	if !ok {
		return nil
	}
	reply.TaskID = task.ID()

	return nil
}

func (m *Master) FinishReduceTask(args *FinishReduceTaskArgs, reply *FinishReduceTaskReply) error {
	m.reduceTasks.Confirm(args.TaskID)
	return nil
}

// start a thread that listens for RPCs from worker.go
func (m *Master) server() {
	rpc.Register(m)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := masterSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrmaster.go calls Done() periodically to find out if the entire job has finished.
func (m *Master) Done() bool {
	return m.reduceTasks.Done()
}

// create a Master.
// main/mrmaster.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeMaster(files []string, nReduce int) *Master {
	m := Master{}
	m.nMap = len(files)
	m.nReduce = nReduce

	var mapTasks []*MapTask
	for id, file := range files {
		task := MapTask{id, file}
		mapTasks = append(mapTasks, &task)
	}
	m.mapTasks = NewTaskContainer(mapTasks)

	var reduceTasks []*ReduceTask
	for id := 0; id < nReduce; id++ {
		task := ReduceTask{id}
		reduceTasks = append(reduceTasks, &task)
	}
	m.reduceTasks = NewTaskContainer(reduceTasks)

	m.server()
	return &m
}
