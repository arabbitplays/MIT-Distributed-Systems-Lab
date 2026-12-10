package mr

import (
	"sync"
	"time"
)

type Task interface {
	ID() int
}

type TaskInFlight[T Task] struct {
	task      T
	timestamp time.Time
}

type TaskContainer[T Task] struct {
	mu   sync.Mutex
	done bool

	tasks         []T
	tasksInFlight map[int]TaskInFlight[T]
}

const period = time.Second
const timeout = 10 * time.Second

func NewTaskContainer[T Task](tasks []T) *TaskContainer[T] {
	container := TaskContainer[T]{
		tasks:         tasks,
		tasksInFlight: make(map[int]TaskInFlight[T]),
	}
	go container.runChecks()
	return &container
}

func (c *TaskContainer[T]) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.done
}

func (c *TaskContainer[T]) Pop() (T, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(c.tasks) == 0 {
		var null T
		return null, false
	}

	task := c.tasks[0]
	c.tasks = c.tasks[1:]

	taskInFlight := TaskInFlight[T]{task, time.Now()}
	c.tasksInFlight[task.ID()] = taskInFlight

	return task, true
}

func (c *TaskContainer[T]) Confirm(id int) {
	c.mu.Lock()
	defer c.mu.Unlock()

	delete(c.tasksInFlight, id)
}

func (c *TaskContainer[T]) checkDone() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	return len(c.tasks) == 0 && len(c.tasksInFlight) == 0
}

func (c *TaskContainer[T]) runChecks() {
	ticker := time.NewTicker(period)
	defer ticker.Stop()

	for range ticker.C {
		if c.checkDone() {
			c.mu.Lock()
			defer c.mu.Unlock()
			c.done = true
			break
		}
		c.checkCrashs()
	}
}

func (c *TaskContainer[T]) checkCrashs() {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()
	for taskID, taskInFlight := range c.tasksInFlight {
		diff := now.Sub(taskInFlight.timestamp)
		if diff > timeout {
			task := taskInFlight.task
			c.tasks = append(c.tasks, task)
			delete(c.tasksInFlight, taskID)
		}
	}

}
