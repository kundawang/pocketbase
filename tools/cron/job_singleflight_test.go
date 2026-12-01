package cron

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// sfGateJob is a controllable blocking job: every invocation signals
// `started` and then blocks until `release` is closed. It records the
// total number of invocations and the current/max concurrency.
type sfGateJob struct {
	started   chan struct{}
	release   chan struct{}
	calls     atomic.Int32
	active    atomic.Int32
	maxActive atomic.Int32
}

func newSfGateJob() *sfGateJob {
	return &sfGateJob{
		started: make(chan struct{}, 64),
		release: make(chan struct{}),
	}
}

func (g *sfGateJob) fn() {
	g.calls.Add(1)

	current := g.active.Add(1)
	for {
		max := g.maxActive.Load()
		if current <= max || g.maxActive.CompareAndSwap(max, current) {
			break
		}
		current = g.active.Load()
	}

	// signal entry (buffered so a signal is never lost)
	select {
	case g.started <- struct{}{}:
	default:
	}

	<-g.release

	g.active.Add(-1)
}

// sfWaitSignal fails the test if ch is not signaled within the timeout.
func sfWaitSignal(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()

	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal(msg + " (timeout waiting for signal)")
	}
}

// sfWaitCalls polls until the gate has recorded at least expected calls.
func sfWaitCalls(t *testing.T, g *sfGateJob, expected int32) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if g.calls.Load() >= expected {
			return
		}
		time.Sleep(time.Millisecond)
	}

	t.Fatalf("Expected %d job calls, got %d (timeout)", expected, g.calls.Load())
}

// sfWaitRunning polls until the job running state matches expected.
func sfWaitRunning(t *testing.T, j *Job, expected bool) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if j.Running() == expected {
			return
		}
		time.Sleep(time.Millisecond)
	}

	t.Fatalf("Expected job Running()==%v, got %v (timeout)", expected, j.Running())
}

// TestJobTryRunSingleFlight verifies that concurrent TryRun calls share a
// single execution: exactly one caller runs the blocking job while all
// competing callers receive false (conflict) and do not execute it.
func TestJobTryRunSingleFlight(t *testing.T) {
	t.Parallel()

	gate := newSfGateJob()
	j := &Job{id: "gate", fn: gate.fn}

	// start the first execution (it blocks inside the gate)
	firstDone := make(chan bool, 1)
	go func() {
		firstDone <- j.TryRun()
	}()

	sfWaitSignal(t, gate.started, "first job execution did not start")
	sfWaitRunning(t, j, true)

	// hammer the same unified entry from many concurrent "manual" triggers
	const contenders = 16
	var wg sync.WaitGroup
	results := make([]bool, contenders)
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i] = j.TryRun()
		}(i)
	}
	wg.Wait()

	for i, ran := range results {
		if ran {
			t.Fatalf("Contending TryRun #%d unexpectedly executed the job while it was already running", i)
		}
	}

	if got := gate.calls.Load(); got != 1 {
		t.Fatalf("Expected exactly 1 job call while blocked, got %d", got)
	}
	if got := gate.maxActive.Load(); got != 1 {
		t.Fatalf("Expected max concurrency 1, got %d", got)
	}
	if !j.Running() {
		t.Fatal("Expected job to still be marked as running")
	}

	// release the blocked execution and wait for the winner to return
	close(gate.release)

	if ran := <-firstDone; !ran {
		t.Fatal("The first TryRun caller should have acquired and run the job")
	}
	sfWaitCalls(t, gate, 1)
	sfWaitRunning(t, j, false)

	// after completion the state is released and a new run is accepted
	if !j.TryRun() {
		t.Fatal("Expected TryRun to run again after the previous execution finished")
	}
	sfWaitCalls(t, gate, 2)
}

// TestJobRunSingleFlight verifies the backward-compatible Run entry (used
// by the scheduler) applies the same mutual exclusion and never overlaps.
func TestJobRunSingleFlight(t *testing.T) {
	t.Parallel()

	gate := newSfGateJob()
	j := &Job{id: "gate-run", fn: gate.fn}

	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		j.Run()
	}()

	sfWaitSignal(t, gate.started, "first Run execution did not start")

	const contenders = 16
	var wg sync.WaitGroup
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			j.Run()
		}()
	}
	wg.Wait()

	if got := gate.calls.Load(); got != 1 {
		t.Fatalf("Expected exactly 1 job call while blocked, got %d", got)
	}
	if got := gate.maxActive.Load(); got != 1 {
		t.Fatalf("Expected max concurrency 1 for the same job, got %d", got)
	}

	close(gate.release)
	<-firstDone
	sfWaitRunning(t, j, false)
}

// TestJobTryRunPanicReleasesState ensures the running flag is cleared even
// when the job function panics, so subsequent triggers can run again.
func TestJobTryRunPanicReleasesState(t *testing.T) {
	t.Parallel()

	j := &Job{
		id: "panic",
		fn: func() {
			panic("controlled boom")
		},
	}

	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("Expected the job panic to propagate from TryRun")
			}
		}()
		j.TryRun()
	}()

	sfWaitRunning(t, j, false)

	ran := false
	j.fn = func() {
		ran = true
	}

	if !j.TryRun() {
		t.Fatal("Expected a new TryRun to be accepted after the panic")
	}
	if !ran {
		t.Fatal("Expected the replacement job function to execute")
	}
}

// TestJobTryRunAsyncPanicReleasesState covers the API-style asynchronous
// entry: the panic is recovered by the routine wrapper and the state is
// still released.
func TestJobTryRunAsyncPanicReleasesState(t *testing.T) {
	t.Parallel()

	j := &Job{
		id: "async-panic",
		fn: func() {
			panic("controlled async boom")
		},
	}

	if !j.TryRunAsync() {
		t.Fatal("Expected TryRunAsync to accept the first trigger")
	}

	sfWaitRunning(t, j, false)

	// the slot must be reusable after the recovered panic
	gate := newSfGateJob()
	j.fn = gate.fn

	if !j.TryRunAsync() {
		t.Fatal("Expected TryRunAsync to accept a trigger after the panic")
	}
	sfWaitSignal(t, gate.started, "job did not start after panic recovery")
	sfWaitRunning(t, j, true)

	if j.TryRunAsync() {
		t.Fatal("Expected concurrent TryRunAsync conflict to be rejected")
	}

	close(gate.release)
	sfWaitCalls(t, gate, 1)
	sfWaitRunning(t, j, false)
}

// TestJobsHaveIndependentSingleFlight ensures the per-job state does not
// serialize different jobs: two blocked jobs run concurrently and a
// conflict on one does not affect the other.
func TestJobsHaveIndependentSingleFlight(t *testing.T) {
	t.Parallel()

	gate1 := newSfGateJob()
	gate2 := newSfGateJob()
	j1 := &Job{id: "job-1", fn: gate1.fn}
	j2 := &Job{id: "job-2", fn: gate2.fn}

	go j1.TryRun()
	go j2.TryRun()

	sfWaitSignal(t, gate1.started, "job-1 did not start")
	sfWaitSignal(t, gate2.started, "job-2 did not start")

	sfWaitRunning(t, j1, true)
	sfWaitRunning(t, j2, true)

	if got := gate1.active.Load(); got != 1 {
		t.Fatalf("Expected job-1 active=1, got %d", got)
	}
	if got := gate2.active.Load(); got != 1 {
		t.Fatalf("Expected job-2 active=1, got %d", got)
	}

	// a competing trigger on job-1 is rejected...
	if j1.TryRun() {
		t.Fatal("Expected conflict for running job-1")
	}
	// ...while job-2 is unaffected and also reports busy for its own contenders
	if j2.TryRun() {
		t.Fatal("Expected conflict for running job-2")
	}

	close(gate1.release)
	close(gate2.release)

	sfWaitCalls(t, gate1, 1)
	sfWaitCalls(t, gate2, 1)
	sfWaitRunning(t, j1, false)
	sfWaitRunning(t, j2, false)
}

// TestCronScheduledAndManualShareSingleFlight is the core race acceptance:
// a scheduled tick (Cron.runDue -> Job.Run) holds the slot while manual
// triggers (both synchronous TryRun and the API-style TryRunAsync) and
// additional scheduled ticks must all be skipped. After release the
// scheduler can trigger the job again and the expression is preserved.
func TestCronScheduledAndManualShareSingleFlight(t *testing.T) {
	t.Parallel()

	c := New()

	gate := newSfGateJob()
	const expr = "* * * * *"

	if err := c.Add("race-job", expr, gate.fn); err != nil {
		t.Fatal(err)
	}

	jobs := c.Jobs()
	if len(jobs) != 1 {
		t.Fatalf("Expected 1 registered job, got %d", len(jobs))
	}
	j := jobs[0]

	if j.Id() != "race-job" {
		t.Fatalf("Expected job id race-job, got %q", j.Id())
	}
	if j.Expression() != expr {
		t.Fatalf("Expected expression %q preserved, got %q", expr, j.Expression())
	}

	// scheduled trigger (same entry used by the cron ticker)
	c.runDue(time.Now())
	sfWaitSignal(t, gate.started, "scheduled run did not start")
	sfWaitRunning(t, j, true)

	// manual synchronous trigger competes with the scheduled run
	if j.TryRun() {
		t.Fatal("Manual TryRun must conflict with the in-progress scheduled run")
	}

	// a second scheduled tick while the first is still blocked must skip
	c.runDue(time.Now())

	// manual API-style asynchronous trigger must also conflict
	if j.TryRunAsync() {
		t.Fatal("Manual TryRunAsync must conflict with the in-progress scheduled run")
	}

	// let any skip-path goroutines settle; the call count must stay at 1
	time.Sleep(50 * time.Millisecond)

	if got := gate.calls.Load(); got != 1 {
		t.Fatalf("Expected only the scheduled execution (1 call), got %d", got)
	}
	if got := gate.maxActive.Load(); got != 1 {
		t.Fatalf("Expected no overlapping executions, max concurrency %d", got)
	}

	// release the scheduled run
	close(gate.release)
	sfWaitCalls(t, gate, 1)
	sfWaitRunning(t, j, false)

	// once released, a later scheduled tick runs the job again, proving
	// the state is released and the original scheduling behavior works
	c.runDue(time.Now())
	sfWaitSignal(t, gate.started, "second scheduled run did not start after release")
	sfWaitCalls(t, gate, 2)

	// the second invocation returns immediately because release is closed
	sfWaitRunning(t, j, false)

	// and a manual trigger after completion is accepted
	if !j.TryRunAsync() {
		t.Fatal("Expected manual trigger to be accepted after the scheduled run finished")
	}
	sfWaitCalls(t, gate, 3)
	sfWaitRunning(t, j, false)
}

// TestCronRunDueDoesNotBlockOtherJobs ensures runDue dispatches all due
// jobs and a blocked job doesn't prevent another due job from running.
func TestCronRunDueDispatchesAllJobs(t *testing.T) {
	t.Parallel()

	c := New()

	blocked := newSfGateJob()
	quickCalls := atomic.Int32{}

	if err := c.Add("blocked", "* * * * *", blocked.fn); err != nil {
		t.Fatal(err)
	}
	if err := c.Add("quick", "* * * * *", func() {
		quickCalls.Add(1)
	}); err != nil {
		t.Fatal(err)
	}

	c.runDue(time.Now())

	sfWaitSignal(t, blocked.started, "blocked job did not start")

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if quickCalls.Load() == 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if got := quickCalls.Load(); got != 1 {
		t.Fatalf("Expected the other due job to run once, got %d", got)
	}

	close(blocked.release)
	sfWaitCalls(t, blocked, 1)
}
