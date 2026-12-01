package apis_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pocketbase/pocketbase/apis"
	"github.com/pocketbase/pocketbase/tests"
)

// sfCronSuperuserToken is a valid long-lived superuser JWT for the cloned
// tests/data fixture (same token used by TestCronsList/TestCronsRun).
const sfCronSuperuserToken = "eyJhbGciOiJIUzI1NiJ9.eyJpZCI6InN5d2JoZWNuaDQ2cmhtMCIsInR5cGUiOiJhdXRoIiwiY29sbGVjdGlvbklkIjoicGJjXzMxNDI2MzU4MjMiLCJleHAiOjI1MjQ2MDQ0NjEsInJlZnJlc2hhYmxlIjp0cnVlfQ.UXgO3j-0BumcugrFjbd7j0M4MQvbrLggLlcu_YNGjoY"

// sfCronGate is a controllable blocking cron job used to deterministically
// reproduce concurrent manual/scheduled triggers.
type sfCronGate struct {
	started chan struct{}
	release chan struct{}
	calls   atomic.Int32
}

func newSfCronGate() *sfCronGate {
	return &sfCronGate{
		started: make(chan struct{}, 128),
		release: make(chan struct{}),
	}
}

func (g *sfCronGate) run() {
	g.calls.Add(1)
	select {
	case g.started <- struct{}{}:
	default:
	}
	<-g.release
}

func sfCronWaitSignal(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal(msg + " (timeout)")
	}
}

func sfCronWaitCalls(t *testing.T, g *sfCronGate, expected int32) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if g.calls.Load() >= expected {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("Expected gate calls >= %d, got %d (timeout)", expected, g.calls.Load())
}

func sfCronWaitJobRunning(t *testing.T, app *tests.TestApp, id string, expected bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, j := range app.Cron().Jobs() {
			if j.Id() == id && j.Running() == expected {
				return
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("Expected cron job %q Running()==%v (timeout)", id, expected)
}

// newSfCronTestMux boots a fresh TestApp with the full API router and an
// idle cron scheduler (the scheduler is started only by the OnServe hook,
// which this helper does not trigger).
func newSfCronTestMux(t *testing.T) (*tests.TestApp, http.Handler) {
	t.Helper()

	app, err := tests.NewTestApp()
	if err != nil {
		t.Fatalf("Failed to initialize test app: %v", err)
	}
	t.Cleanup(func() {
		app.Cron().Stop()
		app.Cleanup()
	})

	router, err := apis.NewRouter(app)
	if err != nil {
		t.Fatalf("Failed to create router: %v", err)
	}

	mux, err := router.BuildMux()
	if err != nil {
		t.Fatalf("Failed to build mux: %v", err)
	}

	// isolate the test from the built-in jobs and ensure the ticker is off
	app.Cron().Stop()
	app.Cron().RemoveAll()

	return app, mux
}

func sfCronDoRequest(t *testing.T, mux http.Handler, method, path, token string) (int, string) {
	t.Helper()

	req := httptest.NewRequest(method, path, nil)
	if token != "" {
		req.Header.Set("Authorization", token)
	}

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	return rec.Code, rec.Body.String()
}

// TestCronRunDoubleManualConflict is the end-to-end acceptance for the
// reported issue: while a controllable job is running, a burst of
// concurrent manual "run" requests must result in exactly one execution
// and every conflicting request receiving an explicit 409 instead of
// running the job again. Other jobs remain triggerable.
func TestCronRunDoubleManualConflict(t *testing.T) {
	t.Parallel()

	app, mux := newSfCronTestMux(t)

	gate := newSfCronGate()
	if err := app.Cron().Add("blocking-job", "* * * * *", gate.run); err != nil {
		t.Fatal(err)
	}

	otherCalls := atomic.Int32{}
	if err := app.Cron().Add("other-job", "* * * * *", func() {
		otherCalls.Add(1)
	}); err != nil {
		t.Fatal(err)
	}

	// first manual click is accepted (204) and the job starts in background
	code, body := sfCronDoRequest(t, mux, http.MethodPost, "/api/crons/blocking-job", sfCronSuperuserToken)
	if code != http.StatusNoContent {
		t.Fatalf("First manual run expected 204, got %d: %s", code, body)
	}
	sfCronWaitSignal(t, gate.started, "Blocking job did not start after first manual run")
	sfCronWaitJobRunning(t, app, "blocking-job", true)

	// the Jobs list keeps exposing the job id and its original expression
	code, body = sfCronDoRequest(t, mux, http.MethodGet, "/api/crons", sfCronSuperuserToken)
	if code != http.StatusOK {
		t.Fatalf("Crons list expected 200, got %d: %s", code, body)
	}
	if !strings.Contains(body, `{"id":"blocking-job","expression":"* * * * *"}`) {
		t.Fatalf("Jobs list did not preserve id/expression entry: %s", body)
	}
	if !strings.Contains(body, `{"id":"other-job","expression":"* * * * *"}`) {
		t.Fatalf("Jobs list missing other-job entry: %s", body)
	}

	// a different job is not blocked by the running one
	code, body = sfCronDoRequest(t, mux, http.MethodPost, "/api/crons/other-job", sfCronSuperuserToken)
	if code != http.StatusNoContent {
		t.Fatalf("Other job run expected 204, got %d: %s", code, body)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && otherCalls.Load() != 1 {
		time.Sleep(time.Millisecond)
	}
	if got := otherCalls.Load(); got != 1 {
		t.Fatalf("Expected other-job to run once despite blocking job, got %d", got)
	}

	// burst of concurrent manual clicks on the SAME already-running job
	const contenders = 8
	var wg sync.WaitGroup
	codes := make([]int, contenders)
	bodies := make([]string, contenders)
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			codes[i], bodies[i] = sfCronDoRequest(t, mux, http.MethodPost, "/api/crons/blocking-job", sfCronSuperuserToken)
		}(i)
	}
	wg.Wait()

	for i, status := range codes {
		if status != http.StatusConflict {
			t.Fatalf("Concurrent manual click #%d expected 409 Conflict, got %d (body: %s)", i, status, bodies[i])
		}
		if !strings.Contains(bodies[i], `"status":409`) {
			t.Fatalf("Conflict response #%d missing status field: %s", i, bodies[i])
		}
		if !strings.Contains(strings.ToLower(bodies[i]), "already running") {
			t.Fatalf("Conflict response #%d should explicitly state the job is already running: %s", i, bodies[i])
		}
	}

	// the blocked job must still have executed exactly once
	if got := gate.calls.Load(); got != 1 {
		t.Fatalf("Expected exactly 1 execution after the concurrent burst, got %d", got)
	}

	// release the job; the running state must be released afterwards
	close(gate.release)
	sfCronWaitCalls(t, gate, 1)
	sfCronWaitJobRunning(t, app, "blocking-job", false)

	// a subsequent manual click is accepted again (state was released)
	code, body = sfCronDoRequest(t, mux, http.MethodPost, "/api/crons/blocking-job", sfCronSuperuserToken)
	if code != http.StatusNoContent {
		t.Fatalf("Manual run after release expected 204, got %d: %s", code, body)
	}
	sfCronWaitCalls(t, gate, 2)
	sfCronWaitJobRunning(t, app, "blocking-job", false)

	// unknown job keeps the original 404 behavior (not a conflict)
	code, body = sfCronDoRequest(t, mux, http.MethodPost, "/api/crons/missing-job", sfCronSuperuserToken)
	if code != http.StatusNotFound {
		t.Fatalf("Missing job expected 404, got %d: %s", code, body)
	}

	// unauthenticated requests are still rejected before the run logic
	code, _ = sfCronDoRequest(t, mux, http.MethodPost, "/api/crons/blocking-job", "")
	if code != http.StatusUnauthorized {
		t.Fatalf("Unauthenticated run expected 401, got %d", code)
	}
}

// TestCronRunConcurrentBurstSingleWinner fires a burst of truly concurrent
// manual requests at an idle blocking job. Exactly one request must win the
// per-job single-flight slot (204) and start the job; all others must get
// an explicit 409 and no additional execution may happen.
func TestCronRunConcurrentBurstSingleWinner(t *testing.T) {
	t.Parallel()

	app, mux := newSfCronTestMux(t)

	gate := newSfCronGate()
	if err := app.Cron().Add("burst-job", "* * * * *", gate.run); err != nil {
		t.Fatal(err)
	}

	const contenders = 12
	var wg sync.WaitGroup
	codes := make([]int, contenders)
	bodies := make([]string, contenders)

	start := make(chan struct{})
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start // release all requests at the same instant
			codes[i], bodies[i] = sfCronDoRequest(t, mux, http.MethodPost, "/api/crons/burst-job", sfCronSuperuserToken)
		}(i)
	}
	close(start)
	wg.Wait()

	var accepted, conflicted int
	for i, status := range codes {
		switch status {
		case http.StatusNoContent:
			accepted++
		case http.StatusConflict:
			conflicted++
			if !strings.Contains(strings.ToLower(bodies[i]), "already running") {
				t.Fatalf("Conflict #%d missing explicit message: %s", i, bodies[i])
			}
		default:
			t.Fatalf("Click #%d unexpected status %d: %s", i, status, bodies[i])
		}
	}

	if accepted != 1 {
		t.Fatalf("Expected exactly 1 accepted (204) manual trigger, got %d (conflicts=%d)", accepted, conflicted)
	}
	if conflicted != contenders-1 {
		t.Fatalf("Expected %d conflicts, got %d", contenders-1, conflicted)
	}

	sfCronWaitSignal(t, gate.started, "Winning burst execution did not start")
	if got := gate.calls.Load(); got != 1 {
		t.Fatalf("Expected exactly 1 job execution from the burst, got %d", got)
	}
	sfCronWaitJobRunning(t, app, "burst-job", true)

	close(gate.release)
	sfCronWaitCalls(t, gate, 1)
	sfCronWaitJobRunning(t, app, "burst-job", false)
}

// TestCronRunScheduledManualRace verifies the shared mutex between the
// real scheduler ticker and a manual HTTP trigger: a scheduled run that
// blocks the job causes the manual request to receive 409 and no second
// execution to start.
func TestCronRunScheduledManualRace(t *testing.T) {
	t.Parallel()

	app, mux := newSfCronTestMux(t)

	gate := newSfCronGate()
	if err := app.Cron().Add("race-job", "* * * * *", gate.run); err != nil {
		t.Fatal(err)
	}

	// short tick interval so the scheduler's initial due dispatch happens
	// quickly; the "* * * * *" expression is due for every tick moment.
	app.Cron().SetInterval(25 * time.Millisecond)
	app.Cron().Start()
	t.Cleanup(func() { app.Cron().Stop() })

	// the scheduler dispatches the due job and it blocks on the gate
	sfCronWaitSignal(t, gate.started, "Scheduled run did not start")
	sfCronWaitJobRunning(t, app, "race-job", true)

	// manual trigger races with the scheduled execution -> explicit conflict
	code, body := sfCronDoRequest(t, mux, http.MethodPost, "/api/crons/race-job", sfCronSuperuserToken)
	if code != http.StatusConflict {
		t.Fatalf("Manual trigger during scheduled run expected 409, got %d: %s", code, body)
	}
	if !strings.Contains(strings.ToLower(body), "already running") {
		t.Fatalf("Expected explicit already-running conflict message, got: %s", body)
	}

	// a second manual attempt while the scheduler is still blocked also loses
	code, _ = sfCronDoRequest(t, mux, http.MethodPost, "/api/crons/race-job", sfCronSuperuserToken)
	if code != http.StatusConflict {
		t.Fatalf("Second manual trigger expected 409, got %d", code)
	}

	if got := gate.calls.Load(); got != 1 {
		t.Fatalf("Expected the scheduled execution to be the only call, got %d", got)
	}

	// release and stop the scheduler before it can dispatch further ticks
	close(gate.release)
	app.Cron().Stop()

	sfCronWaitCalls(t, gate, 1)
	sfCronWaitJobRunning(t, app, "race-job", false)

	// with the scheduler stopped and the slot free, manual runs work again
	code, body = sfCronDoRequest(t, mux, http.MethodPost, "/api/crons/race-job", sfCronSuperuserToken)
	if code != http.StatusNoContent {
		t.Fatalf("Manual run after race expected 204, got %d: %s", code, body)
	}
	sfCronWaitCalls(t, gate, 2)
	sfCronWaitJobRunning(t, app, "race-job", false)
}
