# MIT Distributed Systems Lab

Lay exersises for 6.824 Distributes Systems of spring 2020. Initial commit cloned via `git clone git://g.csail.mit.edu/6.824-golabs-2020 6.824`, homespage with description is [here](http://nil.csail.mit.edu/6.824/2020/).

## Map Reduce

The job is to implement `src/mr/master.go` and `src/mr/worker.go`. The framework builds application code from `mrapps/` as a plugin and uses it to call the MapReduce. 

Run sequential version with

```bash
cd src/main
go build -buildmode=plugin ../mrapps/wc.go
rm mr-out*
go run mrsequential.go wc.so pg*.txt
more mr-out-0
```

Run a master and a worker with

```bash
go build -buildmode=plugin ../mrapps/wc.go
go run mrmaster.go pg-*.txt
# in one or more shells
go run mrworker.go wc.so
```

Run tests with 

```bash
sh test-mr.sh
```

 A few rules:
- The map phase should divide the intermediate keys into buckets for nReduce reduce tasks, where nReduce is the argument that main/mrmaster.go passes to MakeMaster().
- The worker implementation should put the output of the X'th reduce task in the file mr-out-X.
- A mr-out-X file should contain one line per Reduce function output. The line should be generated with the Go "%v %v" format, called with the key and value. Have a look in main/mrsequential.go for the line commented "this is the correct format". The test script will fail if your implementation deviates too much from this format.
- The worker should put intermediate Map output in files in the current directory, where your worker can later read them as input to Reduce tasks.
- main/mrmaster.go expects mr/master.go to implement a Done() method that returns true when the MapReduce job is completely finished; at that point, mrmaster.go will exit.
- When the job is completely finished, the worker processes should exit. A simple way to implement this is to use the return value from call(): if the worker fails to contact the master, it can assume that the master has exited because the job is done, and so the worker can terminate too. Depending on your design, you might also find it helpful to have a "please exit" pseudo-task that the master can give to workers. 
