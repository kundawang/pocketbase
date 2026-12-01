package apis

import (
	"context"
	"fmt"
	"sync"
	"time"

	"golang.org/x/sync/semaphore"
)

// thumbGenFunc performs a single thumbnail generation attempt for a key.
//
// The context passed to it is owned by the shared generation task and is
// canceled when the task is abandoned (i.e. all of its waiters have gone
// away). Implementations should make a best effort to respect it so that
// an abandoned attempt does not keep working or leave partial artifacts.
type thumbGenFunc func(ctx context.Context) error

// thumbGenerator deduplicates concurrent thumbnail generation requests
// for the same thumb key.
//
// For each key at most one generation task runs at a time. Every concurrent
// request for the key waits on the same task, but each request waits with
// its own context: canceling a single request only removes that request's
// waiter and never cancels the shared task while other waiters remain.
//
// The generation task is driven by a detached context (not by any request
// context), so the first request to arrive (the task leader) can disconnect
// without failing the generation for the other requests.
//
// Concurrency is bounded by a weighted semaphore and a task waits at most
// maxWait for a free slot (preserving the PB_THUMBS_MAX_WORKERS and
// PB_THUMBS_MAX_WAIT configuration semantics). A failed or timed-out task is
// removed from the registry so that subsequent requests can retry.
type thumbGenerator struct {
	// sem bounds the number of thumbnail generations running concurrently.
	sem *semaphore.Weighted

	// maxWait is the maximum time a generation task waits for a free
	// semaphore slot before it fails with context.DeadlineExceeded.
	maxWait time.Duration

	mu    sync.Mutex
	tasks map[string]*thumbGenTask
}

// thumbGenTask is a single shared generation attempt for one thumb key.
type thumbGenTask struct {
	key string

	// done is closed once the generation attempt has finished and err is
	// populated. It is safe to read err after <-done.
	done chan struct{}
	err  error

	// genCtx/genCancel own the lifetime of the shared generation. They are
	// derived from context.Background and are canceled only when the task
	// is abandoned (the last waiter detached) or the task is finished.
	genCtx    context.Context
	genCancel context.CancelFunc

	// waiters tracks the currently waiting requests. All access is guarded
	// by thumbGenerator.mu.
	waiters map[*thumbGenWaiter]struct{}
}

// thumbGenWaiter represents one request waiting on a shared task.
type thumbGenWaiter struct {
	ctx context.Context
}

// newThumbGenerator creates a thumbGenerator with the provided concurrency
// limit and maximum slot-wait duration.
func newThumbGenerator(maxWorkers int64, maxWait time.Duration) *thumbGenerator {
	if maxWorkers <= 0 {
		maxWorkers = 1
	}
	if maxWait <= 0 {
		maxWait = time.Minute
	}

	return &thumbGenerator{
		sem:     semaphore.NewWeighted(maxWorkers),
		maxWait: maxWait,
		tasks:   make(map[string]*thumbGenTask),
	}
}

// Wait joins the generation task for key, starting a new task (and its
// background generation goroutine) on the first call for the key.
//
// The returned error is the shared generation error for requests that are
// still waiting when the task finishes, or the calling request's context
// error if that request is canceled/times out while waiting.
//
// The generate function is invoked exactly once per task, by the task's
// leader goroutine; the generate argument of joining callers is ignored.
func (g *thumbGenerator) Wait(ctx context.Context, key string, generate thumbGenFunc) error {
	if ctx == nil {
		ctx = context.Background()
	}

	g.mu.Lock()
	task, exists := g.tasks[key]
	if !exists {
		genCtx, genCancel := context.WithCancel(context.Background())
		task = &thumbGenTask{
			key:       key,
			done:      make(chan struct{}),
			genCtx:    genCtx,
			genCancel: genCancel,
			waiters:   make(map[*thumbGenWaiter]struct{}),
		}
		g.tasks[key] = task

		// The task goroutine is the only place where generation runs; it
		// always exits and releases the semaphore slot it may have acquired.
		go g.runTask(task, generate)
	}

	waiter := &thumbGenWaiter{ctx: ctx}
	task.waiters[waiter] = struct{}{}
	g.mu.Unlock()

	// Honor an already canceled request without entering the select.
	if err := ctx.Err(); err != nil {
		g.detachWaiter(task, waiter)
		return err
	}

	select {
	case <-task.done:
		// The shared generation finished. Note that we don't detach the
		// waiter here; the task is terminal and finishTask has already
		// removed it from the registry.
		return task.err
	case <-ctx.Done():
		g.detachWaiter(task, waiter)
		return ctx.Err()
	}
}

// detachWaiter removes a canceled waiter from its task and, if it was the
// last waiter, abandons the task: its generation context is canceled and
// the task is removed from the registry so that a later request starts a
// fresh attempt (retry).
func (g *thumbGenerator) detachWaiter(task *thumbGenTask, waiter *thumbGenWaiter) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if _, ok := task.waiters[waiter]; !ok {
		return
	}
	delete(task.waiters, waiter)

	// A finished task is terminal and its result is delivered via done;
	// there is nothing to cancel or remove.
	select {
	case <-task.done:
		return
	default:
	}

	if len(task.waiters) > 0 {
		// Other requests are still waiting: the shared generation must
		// continue unaffected by this request's cancellation.
		return
	}

	// Last waiter gone: stop the shared attempt and unregister the task.
	// Only remove the registry entry if it still points at this task; a
	// retry may already have replaced it.
	task.genCancel()
	if g.tasks[task.key] == task {
		delete(g.tasks, task.key)
	}
}

// runTask executes a single generation task: it first acquires a concurrency
// slot (bounded by maxWait and by task abandonment), then runs generate.
func (g *thumbGenerator) runTask(task *thumbGenTask, generate thumbGenFunc) {
	defer task.genCancel()

	acquireCtx, cancelAcquire := context.WithTimeout(task.genCtx, g.maxWait)
	defer cancelAcquire()

	if err := g.sem.Acquire(acquireCtx, 1); err != nil {
		g.finishTask(task, err)
		return
	}
	defer g.sem.Release(1)

	// A panicking generator must fail the shared task (and be retryable)
	// instead of crashing the process or leaving the task registry behind.
	var err error
	func() {
		defer func() {
			if rec := recover(); rec != nil {
				err = fmt.Errorf("thumbnail generation panicked: %v", rec)
			}
		}()
		err = generate(task.genCtx)
	}()

	g.finishTask(task, err)
}

// finishTask records the terminal result, wakes all waiters and removes the
// task from the registry (unless a newer retry task already replaced it).
func (g *thumbGenerator) finishTask(task *thumbGenTask, err error) {
	g.mu.Lock()
	task.err = err
	close(task.done)
	if g.tasks[task.key] == task {
		delete(g.tasks, task.key)
	}
	g.mu.Unlock()
}

// activeTasks returns the number of currently registered tasks. It is
// intended for tests and diagnostics.
func (g *thumbGenerator) activeTasks() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.tasks)
}

// waiterCount returns the number of waiters currently registered for key.
// It is intended for tests and diagnostics.
func (g *thumbGenerator) waiterCount(key string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	task, ok := g.tasks[key]
	if !ok {
		return 0
	}
	return len(task.waiters)
}
