package apis_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pocketbase/pocketbase/apis"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tests"
)

// This file contains the acceptance verification for the atomic per-account
// OTP decision:
//
//   - 20 controlled concurrent requests for the same account must not exceed
//     the OTP quota (10 recent OTPs): exactly 10 codes are created and the
//     remaining requests reuse the newest issued OTP. Every response otpId
//     must resolve to an existing OTP whose delivered code validates.
//   - Simulated mail delivery failures must remove the undelivered OTPs and
//     must not leave a code that can be reused by later requests.
//   - Concurrent requests for different accounts are counted independently.
//   - Unknown emails keep the uniform dummy 200 response (enumeration
//     protection) and never trigger mail or OTP persistence.
//
// The tests are intentionally race-clean and are expected to be run with
// `go test -race ./apis/ -run TestRecordRequestOTPConcurrent`.

const (
	otpAcceptConcurrentRequests = 20
	otpAcceptQuota              = 10 // 10 non-expired OTPs -> further requests reuse
	otpAcceptUserAEmail         = "test@example.com"
	otpAcceptUserBEmail         = "test2@example.com"
	otpAcceptUnknownEmail       = "does-not-exist@example.com"
)

// otpAcceptResult is a single collected HTTP response.
type otpAcceptResult struct {
	Status int
	OTPID  string
	Body   string
}

// otpAcceptMailAttempt records one OTP mail hook invocation.
type otpAcceptMailAttempt struct {
	OTPID  string
	Code   string
	Failed bool
}

// otpAcceptMailRecorder instruments the OTP mail event: it captures the
// otpId/code of every attempt and can force all deliveries to fail.
type otpAcceptMailRecorder struct {
	mu       sync.Mutex
	attempts []otpAcceptMailAttempt
	failAll  atomic.Bool
}

func (r *otpAcceptMailRecorder) bind(app *tests.TestApp) {
	app.OnMailerRecordOTPSend("users").BindFunc(func(e *core.MailerRecordEvent) error {
		otpID, _ := e.Meta["otpId"].(string)
		code, _ := e.Meta["password"].(string)
		failed := r.failAll.Load()

		r.mu.Lock()
		r.attempts = append(r.attempts, otpAcceptMailAttempt{
			OTPID:  otpID,
			Code:   code,
			Failed: failed,
		})
		r.mu.Unlock()

		if failed {
			// simulate an SMTP/transport delivery failure without calling Next
			return errors.New("simulated OTP mail delivery failure")
		}

		return e.Next()
	})
}

func (r *otpAcceptMailRecorder) snapshot() []otpAcceptMailAttempt {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := make([]otpAcceptMailAttempt, len(r.attempts))
	copy(out, r.attempts)
	return out
}

func (r *otpAcceptMailRecorder) codeByOTPID() map[string]string {
	out := map[string]string{}
	for _, a := range r.snapshot() {
		if !a.Failed {
			out[a.OTPID] = a.Code
		}
	}
	return out
}

// otpAcceptNewApp boots a fresh isolated test app with the mail recorder.
func otpAcceptNewApp(t *testing.T, rec *otpAcceptMailRecorder) *tests.TestApp {
	t.Helper()

	app, err := tests.NewTestApp()
	if err != nil {
		t.Fatalf("Failed to initialize test app: %v", err)
	}
	t.Cleanup(app.Cleanup)

	if rec != nil {
		rec.bind(app)
	}

	return app
}

// otpAcceptBuildMux builds the HTTP mux for the app.
func otpAcceptBuildMux(t *testing.T, app *tests.TestApp) http.Handler {
	t.Helper()

	router, err := apis.NewRouter(app)
	if err != nil {
		t.Fatalf("Failed to create router: %v", err)
	}

	mux, err := router.BuildMux()
	if err != nil {
		t.Fatalf("Failed to build mux: %v", err)
	}

	return mux
}

// otpAcceptDoRequest performs one POST request-otp call.
func otpAcceptDoRequest(t *testing.T, mux http.Handler, email string) otpAcceptResult {
	t.Helper()

	body := fmt.Sprintf(`{"email":%q}`, email)
	req := httptest.NewRequest(
		http.MethodPost,
		"/api/collections/users/request-otp",
		bytes.NewReader([]byte(body)),
	)
	req.Header.Set("content-type", "application/json")

	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, req)

	result := otpAcceptResult{
		Status: recorder.Code,
		Body:   recorder.Body.String(),
	}

	var parsed struct {
		OTPID string `json:"otpId"`
	}
	_ = json.Unmarshal(recorder.Body.Bytes(), &parsed)
	result.OTPID = parsed.OTPID

	return result
}

// otpAcceptFireConcurrent releases n requests simultaneously behind a barrier
// and returns the per-request results in launch order.
func otpAcceptFireConcurrent(t *testing.T, mux http.Handler, email string, n int) []otpAcceptResult {
	t.Helper()

	results := make([]otpAcceptResult, n)
	start := make(chan struct{})

	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i] = otpAcceptDoRequest(t, mux, email)
		}(i)
	}

	close(start)
	wg.Wait()

	return results
}

// otpAcceptWaitUntil polls fn until it returns true or the timeout elapses.
func otpAcceptWaitUntil(t *testing.T, timeout time.Duration, msg string, fn func() bool) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}

	if !fn() {
		t.Fatalf("Timed out after %s waiting for: %s", timeout, msg)
	}
}

// otpAcceptOTPsForEmail returns all OTP rows for the user with the given email.
func otpAcceptOTPsForEmail(t *testing.T, app *tests.TestApp, email string) []*core.OTP {
	t.Helper()

	user, err := app.FindAuthRecordByEmail("users", email)
	if err != nil {
		t.Fatalf("Failed to find user %q: %v", email, err)
	}

	otps, err := app.FindAllOTPsByRecord(user)
	if err != nil {
		t.Fatalf("Failed to find OTPs for %q: %v", email, err)
	}

	return otps
}

// otpAcceptCountAllOTPs counts every OTP row in the app database.
func otpAcceptCountAllOTPs(t *testing.T, app *tests.TestApp) int {
	t.Helper()

	records, err := app.FindRecordsByFilter(core.CollectionNameOTPs, "", "", 0, 0)
	if err != nil {
		t.Fatalf("Failed to list OTP records: %v", err)
	}

	return len(records)
}

// otpAcceptAssertAllResponsesOK fails if any result is not a 200 with otpId.
func otpAcceptAssertAllResponsesOK(t *testing.T, results []otpAcceptResult) {
	t.Helper()

	for i, r := range results {
		if r.Status != http.StatusOK {
			t.Fatalf("request #%d: expected status 200, got %d (body=%s)", i, r.Status, r.Body)
		}
		if r.OTPID == "" {
			t.Fatalf("request #%d: expected non-empty otpId, body=%s", i, r.Body)
		}
	}
}

// TestRecordRequestOTPConcurrentSameAccountLimit verifies the headline fix:
// 20 simultaneous requests for one account create at most the quota (10)
// OTPs; all other responses reuse the newest issued OTP, and every returned
// otpId is backed by a delivered code that validates.
func TestRecordRequestOTPConcurrentSameAccountLimit(t *testing.T) {
	t.Parallel()

	rec := &otpAcceptMailRecorder{}
	app := otpAcceptNewApp(t, rec)

	// The fixture enables MFA for users; disable it so the final
	// auth-with-otp call completes as a plain OTP login (the request-otp
	// flow itself is unaffected by the MFA setting).
	usersCol, err := app.FindCollectionByNameOrId("users")
	if err != nil {
		t.Fatalf("Failed to load users collection: %v", err)
	}
	usersCol.MFA.Enabled = false
	if err := app.Save(usersCol); err != nil {
		t.Fatalf("Failed to disable MFA for users: %v", err)
	}

	mux := otpAcceptBuildMux(t, app)

	results := otpAcceptFireConcurrent(t, mux, otpAcceptUserAEmail, otpAcceptConcurrentRequests)
	otpAcceptAssertAllResponsesOK(t, results)

	// Wait for the 10 background emails and their sentTo updates to settle.
	otpAcceptWaitUntil(t, 15*time.Second, "10 OTP emails sent", func() bool {
		return app.TestMailer.TotalSend() == otpAcceptQuota
	})
	otpAcceptWaitUntil(t, 15*time.Second, "all OTPs marked as sentTo", func() bool {
		otps := otpAcceptOTPsForEmail(t, app, otpAcceptUserAEmail)
		if len(otps) != otpAcceptQuota {
			return false
		}
		for _, o := range otps {
			if o.SentTo() == "" {
				return false
			}
		}
		return true
	})

	otps := otpAcceptOTPsForEmail(t, app, otpAcceptUserAEmail)
	if len(otps) != otpAcceptQuota {
		t.Fatalf("expected exactly %d OTP rows after %d concurrent requests, got %d",
			otpAcceptQuota, otpAcceptConcurrentRequests, len(otps))
	}

	dbByID := make(map[string]*core.OTP, len(otps))
	for _, o := range otps {
		dbByID[o.Id] = o
	}

	// Response otpIds must be a subset of the available OTP rows and must
	// collapse to exactly the quota of distinct codes.
	idCounts := make(map[string]int)
	for _, r := range results {
		idCounts[r.OTPID]++
		if _, ok := dbByID[r.OTPID]; !ok {
			t.Fatalf("response otpId %q does not match any available OTP row", r.OTPID)
		}
	}

	if len(idCounts) != otpAcceptQuota {
		t.Fatalf("expected %d distinct response otpIds, got %d: %v",
			otpAcceptQuota, len(idCounts), idCounts)
	}

	// Exactly one OTP (the last created, i.e. the newest) is returned by its
	// own creating request plus the 10 reuse requests -> 11 responses. The
	// other 9 OTPs are each returned only by their creating request.
	var sharedID string
	sharedCount := 0
	for id, n := range idCounts {
		if n > 1 {
			sharedID = id
			sharedCount = n
		}
	}
	if sharedID == "" {
		t.Fatalf("expected one reused OTP id with multiple responses, counts=%v", idCounts)
	}
	if sharedCount != otpAcceptConcurrentRequests-otpAcceptQuota+1 {
		t.Fatalf("expected the reused OTP to appear %d times (1 creator + %d reusers), got %d (counts=%v)",
			otpAcceptConcurrentRequests-otpAcceptQuota+1,
			otpAcceptConcurrentRequests-otpAcceptQuota,
			sharedCount, idCounts)
	}
	if newestID := otps[0].Id; sharedID != newestID {
		t.Fatalf("reused id %q is not the newest OTP %q (ordering tie-break issue?)", sharedID, newestID)
	}
	for id, n := range idCounts {
		if id == sharedID {
			continue
		}
		if n != 1 {
			t.Fatalf("newly created OTP %q expected exactly 1 response, got %d (counts=%v)", id, n, idCounts)
		}
	}

	// Every response code must be consistent with the captured delivery and
	// must validate against the stored OTP password hash.
	codeByID := rec.codeByOTPID()
	if len(codeByID) != otpAcceptQuota {
		t.Fatalf("expected %d delivered codes captured, got %d", otpAcceptQuota, len(codeByID))
	}
	for id, otp := range dbByID {
		code, ok := codeByID[id]
		if !ok {
			t.Fatalf("OTP %q has no successfully delivered code", id)
		}
		if !otp.ValidatePassword(code) {
			t.Fatalf("delivered code for OTP %q does not validate", id)
		}
	}

	// End-to-end proof that the most-reused response id carries a usable code:
	// complete the OTP authentication flow with the code from its email.
	authBody := fmt.Sprintf(`{"otpId":%q,"password":%q}`, sharedID, codeByID[sharedID])
	authReq := httptest.NewRequest(http.MethodPost, "/api/collections/users/auth-with-otp", bytes.NewReader([]byte(authBody)))
	authReq.Header.Set("content-type", "application/json")
	authRecorder := httptest.NewRecorder()
	mux.ServeHTTP(authRecorder, authReq)

	if authRecorder.Code != http.StatusOK {
		t.Fatalf("auth-with-otp for reused code: expected 200, got %d body=%s",
			authRecorder.Code, authRecorder.Body.String())
	}
	if !strings.Contains(authRecorder.Body.String(), `"token"`) {
		t.Fatalf("auth-with-otp response missing token: %s", authRecorder.Body.String())
	}
}

// TestRecordRequestOTPConcurrentMailFailureCleanup verifies that when all mail
// deliveries fail under a 20-request burst, every undelivered OTP is removed
// (so none can be reused), no mail is sent, and the account recovers with a
// fresh delivered code once delivery is restored.
func TestRecordRequestOTPConcurrentMailFailureCleanup(t *testing.T) {
	t.Parallel()

	rec := &otpAcceptMailRecorder{}
	app := otpAcceptNewApp(t, rec)
	mux := otpAcceptBuildMux(t, app)

	// Phase 1: all mail attempts fail while 20 requests hit concurrently.
	rec.failAll.Store(true)
	results := otpAcceptFireConcurrent(t, mux, otpAcceptUserAEmail, otpAcceptConcurrentRequests)
	otpAcceptAssertAllResponsesOK(t, results)

	// All failed OTP rows must be cleaned up by the background workers.
	otpAcceptWaitUntil(t, 20*time.Second, "all failed OTPs deleted", func() bool {
		return len(otpAcceptOTPsForEmail(t, app, otpAcceptUserAEmail)) == 0
	})

	attempts := rec.snapshot()
	if len(attempts) == 0 {
		t.Fatal("expected at least one OTP mail attempt")
	}
	if app.TestMailer.TotalSend() != 0 {
		t.Fatalf("expected 0 actually delivered mails, got %d", app.TestMailer.TotalSend())
	}
	for _, a := range attempts {
		if !a.Failed {
			t.Fatalf("expected every mail attempt to fail, got successful attempt %+v", a)
		}
		if _, err := app.FindOTPById(a.OTPID); err == nil {
			t.Fatalf("undelivered OTP %q survived the failure cleanup and could be reused", a.OTPID)
		}
	}

	// Every response otpId from the failing burst must now be absent.
	for _, r := range results {
		if _, err := app.FindOTPById(r.OTPID); err == nil {
			t.Fatalf("response otpId %q from a failed send still exists", r.OTPID)
		}
	}

	// Phase 2: restore delivery and request again -> a fresh OTP is created,
	// delivered and usable (no stale failed code is reused).
	rec.failAll.Store(false)

	recovery := otpAcceptDoRequest(t, mux, otpAcceptUserAEmail)
	if recovery.Status != http.StatusOK || recovery.OTPID == "" {
		t.Fatalf("recovery request failed: status=%d body=%s", recovery.Status, recovery.Body)
	}

	otpAcceptWaitUntil(t, 15*time.Second, "recovery OTP delivered", func() bool {
		otps := otpAcceptOTPsForEmail(t, app, otpAcceptUserAEmail)
		return len(otps) == 1 && otps[0].SentTo() != ""
	})

	recoveryOTPs := otpAcceptOTPsForEmail(t, app, otpAcceptUserAEmail)
	if len(recoveryOTPs) != 1 {
		t.Fatalf("expected exactly 1 recovery OTP, got %d", len(recoveryOTPs))
	}
	if recoveryOTPs[0].Id != recovery.OTPID {
		t.Fatalf("recovery response otpId %q does not match the surviving OTP %q",
			recovery.OTPID, recoveryOTPs[0].Id)
	}

	codeByID := rec.codeByOTPID()
	code, ok := codeByID[recovery.OTPID]
	if !ok {
		t.Fatalf("recovery OTP %q has no delivered code", recovery.OTPID)
	}
	if !recoveryOTPs[0].ValidatePassword(code) {
		t.Fatal("recovery delivered code does not validate")
	}
}

// TestRecordRequestOTPFailedCodeNeverReused deterministically builds the
// poison scenario: one failed send leaves no row; after 10 successfully
// delivered OTPs, a 20-request concurrent burst must reuse only the newest
// delivered code and must never hand out the earlier failed id.
func TestRecordRequestOTPFailedCodeNeverReused(t *testing.T) {
	t.Parallel()

	rec := &otpAcceptMailRecorder{}
	app := otpAcceptNewApp(t, rec)
	mux := otpAcceptBuildMux(t, app)

	// One failed request; wait for its OTP to be compensated/deleted.
	rec.failAll.Store(true)
	failed := otpAcceptDoRequest(t, mux, otpAcceptUserAEmail)
	if failed.Status != http.StatusOK {
		t.Fatalf("failed-phase request: expected 200, got %d body=%s", failed.Status, failed.Body)
	}
	otpAcceptWaitUntil(t, 15*time.Second, "single failed OTP deleted", func() bool {
		_, err := app.FindOTPById(failed.OTPID)
		return err != nil
	})

	// Issue 10 successful OTPs sequentially to fill the quota.
	rec.failAll.Store(false)
	for i := 0; i < otpAcceptQuota; i++ {
		r := otpAcceptDoRequest(t, mux, otpAcceptUserAEmail)
		if r.Status != http.StatusOK {
			t.Fatalf("seed request #%d: expected 200, got %d body=%s", i, r.Status, r.Body)
		}
	}

	otpAcceptWaitUntil(t, 15*time.Second, "10 seed OTPs delivered", func() bool {
		otps := otpAcceptOTPsForEmail(t, app, otpAcceptUserAEmail)
		if len(otps) != otpAcceptQuota {
			return false
		}
		for _, o := range otps {
			if o.SentTo() == "" {
				return false
			}
		}
		return true
	})

	// Concurrent burst over the quota: all requests must reuse the newest
	// delivered OTP.
	results := otpAcceptFireConcurrent(t, mux, otpAcceptUserAEmail, otpAcceptConcurrentRequests)
	otpAcceptAssertAllResponsesOK(t, results)

	otps := otpAcceptOTPsForEmail(t, app, otpAcceptUserAEmail)
	if len(otps) != otpAcceptQuota {
		t.Fatalf("quota changed after reuse burst: expected %d OTPs, got %d", otpAcceptQuota, len(otps))
	}
	newestID := otps[0].Id

	for _, r := range results {
		if r.OTPID == failed.OTPID {
			t.Fatalf("a request reused the failed/undelivered OTP %q", failed.OTPID)
		}
		if r.OTPID != newestID {
			t.Fatalf("over-quota concurrent request returned %q, expected newest delivered OTP %q",
				r.OTPID, newestID)
		}
	}

	codeByID := rec.codeByOTPID()
	code, ok := codeByID[newestID]
	if !ok {
		t.Fatalf("reused newest OTP %q has no delivered code", newestID)
	}
	if !otps[0].ValidatePassword(code) {
		t.Fatal("reused OTP code does not validate")
	}
}

// TestRecordRequestOTPConcurrentDifferentAccounts verifies that the per-account
// decision is independent: 20 concurrent requests for each of two accounts
// each enforce their own quota (10 OTPs per account) and responses never
// cross account boundaries.
func TestRecordRequestOTPConcurrentDifferentAccounts(t *testing.T) {
	t.Parallel()

	rec := &otpAcceptMailRecorder{}
	app := otpAcceptNewApp(t, rec)
	mux := otpAcceptBuildMux(t, app)

	const n = otpAcceptConcurrentRequests
	resultsA := make([]otpAcceptResult, n)
	resultsB := make([]otpAcceptResult, n)

	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(2)
		go func(i int) {
			defer wg.Done()
			<-start
			resultsA[i] = otpAcceptDoRequest(t, mux, otpAcceptUserAEmail)
		}(i)
		go func(i int) {
			defer wg.Done()
			<-start
			resultsB[i] = otpAcceptDoRequest(t, mux, otpAcceptUserBEmail)
		}(i)
	}
	close(start)
	wg.Wait()

	otpAcceptAssertAllResponsesOK(t, resultsA)
	otpAcceptAssertAllResponsesOK(t, resultsB)

	otpAcceptWaitUntil(t, 20*time.Second, "20 OTP emails sent for two accounts", func() bool {
		return app.TestMailer.TotalSend() == 2*otpAcceptQuota
	})

	otpsA := otpAcceptOTPsForEmail(t, app, otpAcceptUserAEmail)
	otpsB := otpAcceptOTPsForEmail(t, app, otpAcceptUserBEmail)

	if len(otpsA) != otpAcceptQuota {
		t.Fatalf("account A (%s): expected %d OTPs, got %d", otpAcceptUserAEmail, otpAcceptQuota, len(otpsA))
	}
	if len(otpsB) != otpAcceptQuota {
		t.Fatalf("account B (%s): expected %d OTPs, got %d", otpAcceptUserBEmail, otpAcceptQuota, len(otpsB))
	}

	idsA := map[string]bool{}
	for _, o := range otpsA {
		idsA[o.Id] = true
		if o.SentTo() != otpAcceptUserAEmail {
			t.Fatalf("account A OTP %q sentTo=%q, expected %q", o.Id, o.SentTo(), otpAcceptUserAEmail)
		}
	}
	idsB := map[string]bool{}
	for _, o := range otpsB {
		idsB[o.Id] = true
		if o.SentTo() != otpAcceptUserBEmail {
			t.Fatalf("account B OTP %q sentTo=%q, expected %q", o.Id, o.SentTo(), otpAcceptUserBEmail)
		}
	}

	for id := range idsA {
		if idsB[id] {
			t.Fatal("accounts share OTP ids")
		}
	}

	for i, r := range resultsA {
		if !idsA[r.OTPID] {
			t.Fatalf("account A request #%d returned OTP %q outside its own OTP set", i, r.OTPID)
		}
		if idsB[r.OTPID] {
			t.Fatalf("account A request #%d returned account B OTP %q", i, r.OTPID)
		}
	}
	for i, r := range resultsB {
		if !idsB[r.OTPID] {
			t.Fatalf("account B request #%d returned OTP %q outside its own OTP set", i, r.OTPID)
		}
		if idsA[r.OTPID] {
			t.Fatalf("account B request #%d returned account A OTP %q", i, r.OTPID)
		}
	}

	// Each account independently shows the 11x reused newest-id distribution.
	countsA := map[string]int{}
	for _, r := range resultsA {
		countsA[r.OTPID]++
	}
	countsB := map[string]int{}
	for _, r := range resultsB {
		countsB[r.OTPID]++
	}
	if countsA[otpsA[0].Id] != n-otpAcceptQuota+1 {
		t.Fatalf("account A: newest OTP %q reuse count=%d, expected %d (counts=%v)",
			otpsA[0].Id, countsA[otpsA[0].Id], n-otpAcceptQuota+1, countsA)
	}
	if countsB[otpsB[0].Id] != n-otpAcceptQuota+1 {
		t.Fatalf("account B: newest OTP %q reuse count=%d, expected %d (counts=%v)",
			otpsB[0].Id, countsB[otpsB[0].Id], n-otpAcceptQuota+1, countsB)
	}

	// Codes captured for each account validate against its own OTP rows.
	codeByID := rec.codeByOTPID()
	for _, o := range otpsA {
		if !o.ValidatePassword(codeByID[o.Id]) {
			t.Fatalf("account A OTP %q code mismatch", o.Id)
		}
	}
	for _, o := range otpsB {
		if !o.ValidatePassword(codeByID[o.Id]) {
			t.Fatalf("account B OTP %q code mismatch", o.Id)
		}
	}
}

// TestRecordRequestOTPConcurrentUnknownEmail verifies the enumeration
// protection is preserved under concurrency: unknown emails all receive the
// same-looking 200 with a random dummy otpId, and no mail or OTP row is
// created.
func TestRecordRequestOTPConcurrentUnknownEmail(t *testing.T) {
	t.Parallel()

	rec := &otpAcceptMailRecorder{}
	app := otpAcceptNewApp(t, rec)
	mux := otpAcceptBuildMux(t, app)

	results := otpAcceptFireConcurrent(t, mux, otpAcceptUnknownEmail, otpAcceptConcurrentRequests)
	otpAcceptAssertAllResponsesOK(t, results)

	seen := map[string]bool{}
	for i, r := range results {
		// dummy ids are generated random ids (never the synthetic "otp_*" ids)
		if strings.HasPrefix(r.OTPID, "otp_") {
			t.Fatalf("unknown-email request #%d returned a real-looking OTP id %q", i, r.OTPID)
		}
		if len(r.OTPID) != core.DefaultIdLength {
			t.Fatalf("unknown-email request #%d: dummy otpId %q has unexpected length", i, r.OTPID)
		}
		seen[r.OTPID] = true
	}

	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected no OTP mail attempts for unknown email, got %d", len(rec.snapshot()))
	}
	if app.TestMailer.TotalSend() != 0 {
		t.Fatalf("expected no delivered mails for unknown email, got %d", app.TestMailer.TotalSend())
	}
	if total := otpAcceptCountAllOTPs(t, app); total != 0 {
		t.Fatalf("expected no OTP rows for unknown email, got %d", total)
	}

	// The dummy ids should be fresh random values per request (the protection
	// relies on indistinguishable responses rather than a shared real id).
	if len(seen) != otpAcceptConcurrentRequests {
		t.Fatalf("expected %d distinct dummy otpIds, got %d", otpAcceptConcurrentRequests, len(seen))
	}
}
