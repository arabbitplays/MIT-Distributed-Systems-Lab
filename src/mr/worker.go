package mr

import (
	"fmt"
	"hash/fnv"
	"log"
	"net/rpc"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

type MapFunc func(string, string) []KeyValue
type ReduceFunc func(string, []string) string

type WorkerStruct struct {
	nMap    int
	nReduce int

	mapf    MapFunc
	reducef ReduceFunc
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// main/mrworker.go calls this function.
func Worker(mapf MapFunc, reducef ReduceFunc) {

	nMap, nReduce, _ := Init()
	worker := &WorkerStruct{
		nMap:    nMap,
		nReduce: nReduce,
		mapf:    mapf,
		reducef: reducef,
	}

	for {
		ok, finish, taskID, file := GetMapTask()

		if finish {
			break
		}

		if ok == false {
			time.Sleep(time.Second)
			continue
		}

		worker.WorkMapTask(file, taskID)

		FinishMapTask(taskID)
	}

	for {
		ok, finish, taskID := GetReduceTask()

		if finish {
			break
		}

		if ok == false {
			time.Sleep(time.Second)
			continue
		}

		worker.WorkReduceTask(taskID)
		FinishReduceTask(taskID)
	}
}

func (worker *WorkerStruct) WorkMapTask(fileName string, taskID int) {
	for i := 0; i < worker.nReduce; i++ {
		deleteFile(GetIntermediateFileName(taskID, i))
	}

	input, _ := loadFileAsString(fileName)

	intermediate := worker.mapf(fileName, input)

	intermediateResult := make([][]KeyValue, worker.nReduce)
	for _, kv := range intermediate {
		reduceTaskID := ihash(kv.Key) % worker.nReduce
		intermediateResult[reduceTaskID] = append(intermediateResult[reduceTaskID], kv)
	}

	for reduceTaskID, intermediate := range intermediateResult {
		writeJSONFile(GetIntermediateFileName(taskID, reduceTaskID), intermediate)
	}
}

func (worker *WorkerStruct) WorkReduceTask(taskID int) {
	var intermediate []KeyValue

	for mapTaskID := 0; mapTaskID < worker.nMap; mapTaskID++ {
		loaded, _ := loadJSONFile[[]KeyValue](GetIntermediateFileName(mapTaskID, taskID))
		intermediate = append(intermediate, loaded...)
	}

	shuffled := Shuffle(intermediate)
	var resultLines []string

	for key, values := range shuffled {
		result := worker.reducef(key, values)
		line := fmt.Sprintf("%v %v", key, result)
		resultLines = append(resultLines, line)
	}

	fileName := fmt.Sprintf("mr-out-%d", taskID)
	writeLines(fileName, resultLines)
}

func GetIntermediateFileName(mapTaskID int, reduceTaskID int) string {
	return fmt.Sprintf("mr-inter-%d-%d", mapTaskID, reduceTaskID)
}

func Shuffle(intermediate []KeyValue) map[string][]string {
	result := make(map[string][]string)
	for _, kv := range intermediate {
		result[kv.Key] = append(result[kv.Key], kv.Value)
	}
	return result
}

func Init() (int, int, int) {
	args := InitArgs{}

	reply := InitReply{}

	call("Master.Init", &args, &reply)

	return reply.NMap, reply.NReduce, reply.WorkerID
}

func GetMapTask() (bool, bool, int, string) {
	args := GetMapTaskArgs{}

	reply := GetMapTaskReply{}

	call("Master.GetMapTask", &args, &reply)

	return reply.Ok, reply.Finish, reply.TaskID, reply.Input
}

func FinishMapTask(taskID int) {
	args := FinishMapTaskArgs{}
	args.TaskID = taskID

	reply := FinishMapTaskReply{}

	call("Master.FinishMapTask", &args, &reply)
}

func GetReduceTask() (bool, bool, int) {
	args := GetReduceTaskArgs{}

	reply := GetReduceTaskReply{}

	call("Master.GetReduceTask", &args, &reply)

	return reply.Ok, reply.Finish, reply.TaskID
}

func FinishReduceTask(taskID int) {
	args := FinishReduceTaskArgs{}
	args.TaskID = taskID

	reply := FinishReduceTaskReply{}

	call("Master.FinishReduceTask", &args, &reply)
}

// send an RPC request to the master, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := masterSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
