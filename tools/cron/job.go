package cron

import (
	"encoding/json/v2"
	"sync/atomic"

	"github.com/pocketbase/pocketbase/tools/routine"
)

// Job defines a single registered cron job.
type Job struct {
	fn       func()
	schedule *Schedule
	id       string

	// running is the per-job single-flight state (0 = idle, 1 = running).
	//
	// It is atomically claimed with [atomic.CompareAndSwapInt32] by the
	// unified run entries so that scheduled ticks and manual triggers
	// share the same mutual exclusion. The state is independent for each
	// job, meaning a long-running job never blocks other jobs.
	//
	// A plain int32 (instead of atomic.Bool) is used so that Job remains
	// safely copyable for the value-receiver JSON marshaling.
	running int32
}

// Id returns the cron job id.
func (j *Job) Id() string {
	return j.id
}

// Expression returns the plain cron job schedule expression.
func (j *Job) Expression() string {
	return j.schedule.rawExpr
}

// Running reports whether the job is currently running.
//
// The returned value is only a best-effort observation for introspection;
// trigger decisions must go through the atomic [Job.TryRun] or
// [Job.TryRunAsync] entries.
func (j *Job) Running() bool {
	return atomic.LoadInt32(&j.running) == 1
}

// IsRunning is an alias for [Job.Running].
func (j *Job) IsRunning() bool {
	return j.Running()
}

// Run runs the cron job function through the unified single-flight entry.
//
// If the job is already running - for example because a scheduled tick
// overlaps with a manual run or with a previous still-running tick - the
// call is skipped and the job function is not executed again.
//
// The running state is released when the job function returns or panics
// (the panic then propagates to the caller, which for the scheduler and
// the API is the panic-recovering [routine.FireAndForget] wrapper).
func (j *Job) Run() {
	j.TryRun()
}

// TryRun is the unified single-flight entry shared by every trigger of a
// job (scheduler ticks and manual executions).
//
// It atomically claims the job's run slot and executes the job function
// synchronously in the calling goroutine. It returns:
//
//   - true if this call acquired the slot and executed the job function;
//   - false if the job was already running, in which case the function
//     is not invoked and the caller should treat the trigger as a conflict.
//
// The run slot is always released before TryRun returns, including when
// the job function panics.
func (j *Job) TryRun() bool {
	if !atomic.CompareAndSwapInt32(&j.running, 0, 1) {
		return false
	}

	defer atomic.StoreInt32(&j.running, 0)

	j.execute()

	return true
}

// TryRunAsync is the asynchronous variant of [Job.TryRun] intended for
// fire-and-forget triggers such as the manual cron API endpoint.
//
// It atomically claims the run slot in the calling goroutine (so the
// caller can immediately distinguish an accepted trigger from a
// conflict) and then executes the job function in a separate goroutine
// with automatic panic recovery. It returns false without scheduling
// any execution when the job is already running.
//
// The run slot is released when the job function finishes or panics.
func (j *Job) TryRunAsync() bool {
	if !atomic.CompareAndSwapInt32(&j.running, 0, 1) {
		return false
	}

	routine.FireAndForget(func() {
		defer atomic.StoreInt32(&j.running, 0)

		j.execute()
	})

	return true
}

// execute invokes the registered job function when one is set.
//
// The caller is responsible for owning (and releasing) the running state.
func (j *Job) execute() {
	if j.fn != nil {
		j.fn()
	}
}

// MarshalJSON implements [json.Marshaler] and export the current
// jobs data into valid JSON.
func (j Job) MarshalJSON() ([]byte, error) {
	plain := struct {
		Id         string `json:"id"`
		Expression string `json:"expression"`
	}{
		Id:         j.Id(),
		Expression: j.Expression(),
	}

	return json.Marshal(plain)
}
