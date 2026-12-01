package apis_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/pocketbase/pocketbase/apis"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tests"
)

// recordRLNATIP is the shared egress address of the company NAT in the
// acceptance scenario: both authenticated users and the guest appear to the
// server from the exact same trusted IP.
const recordRLNATIP = "203.0.113.20:51000"

// recordRLForgedHeaders are identity headers that a client might try to use
// to influence the rate limit identity. The rate limiter must ignore all of
// them and rely solely on the validated auth record.
var recordRLForgedHeaders = map[string]string{
	"X-User-Id":        "forged-user-id",
	"X-Record-Id":      "forged-record-id",
	"X-Collection-Id":  "forged-collection-id",
	"X-Auth-Record":    "forged-auth-record",
	"X-Rate-Limit-Key": "rec:forged-collection:forged-record",
}

// recordRLFixture bundles a test app, a built router and the two same-IP
// regular users used by the acceptance scenarios.
type recordRLFixture struct {
	t    *testing.T
	app  *tests.TestApp
	mux  http.Handler
	path string

	usersCol *core.Collection
	userA    *core.Record // seeded test@example.com
	userB    *core.Record // created on demand
	tokenA   string
	tokenB   string
}

// newRecordRLFixture boots a test app with a single rate limit rule on the
// provided path and a matching plain endpoint. Every request is forced to
// originate from recordRLNATIP so that the tests reproduce the NAT setup.
func newRecordRLFixture(t *testing.T, rule core.RateLimitRule, routePath string) *recordRLFixture {
	t.Helper()

	app, err := tests.NewTestApp()
	if err != nil {
		t.Fatalf("Failed to create test app: %v", err)
	}
	t.Cleanup(app.Cleanup)

	// Keep the scenario focused on the rate limiter by avoiding request
	// activity-log writes to the test SQLite db.
	app.Settings().Logs.MaxDays = 0
	app.Settings().RateLimits.Enabled = true
	app.Settings().RateLimits.Rules = []core.RateLimitRule{rule}

	pbRouter, err := apis.NewRouter(app)
	if err != nil {
		t.Fatalf("Failed to create router: %v", err)
	}

	pbRouter.GET(routePath, func(e *core.RequestEvent) error {
		return e.String(http.StatusOK, "ok")
	})

	mux, err := pbRouter.BuildMux()
	if err != nil {
		t.Fatalf("Failed to build mux: %v", err)
	}

	usersCol, err := app.FindCollectionByNameOrId("users")
	if err != nil {
		t.Fatalf("Failed to find users collection: %v", err)
	}

	userA, err := app.FindAuthRecordByEmail(usersCol.Name, "test@example.com")
	if err != nil {
		t.Fatalf("Failed to load seeded user A: %v", err)
	}

	tokenA, err := userA.NewAuthToken()
	if err != nil {
		t.Fatalf("Failed to mint token for user A: %v", err)
	}

	f := &recordRLFixture{
		t:        t,
		app:      app,
		mux:      mux,
		path:     routePath,
		usersCol: usersCol,
		userA:    userA,
		tokenA:   tokenA,
	}

	// A second regular user behind the same NAT IP.
	f.userB = f.createUserB()
	f.tokenB, err = f.userB.NewAuthToken()
	if err != nil {
		t.Fatalf("Failed to mint token for user B: %v", err)
	}

	return f
}

func (f *recordRLFixture) createUserB() *core.Record {
	f.t.Helper()

	userB := core.NewRecord(f.usersCol)
	userB.SetEmail("rate-rl-user-b@example.com")
	userB.SetPassword("rate-test-password-123")
	userB.Set("verified", true)

	if err := f.app.Save(userB); err != nil {
		f.t.Fatalf("Failed to create second user: %v", err)
	}

	// re-fetch to obtain the persisted record (token key, etc.)
	userB, err := f.app.FindAuthRecordByEmail(f.usersCol.Name, "rate-rl-user-b@example.com")
	if err != nil {
		f.t.Fatalf("Failed to reload second user: %v", err)
	}

	return userB
}

// do performs a single request against the fixture router and returns the
// response status code. token empty means a guest request.
func (f *recordRLFixture) do(token string, headers map[string]string) int {
	f.t.Helper()

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, f.path, nil)
	// all clients share the same trusted NAT egress IP
	req.RemoteAddr = recordRLNATIP

	if token != "" {
		req.Header.Set("Authorization", token)
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}

	f.mux.ServeHTTP(rec, req)

	return rec.Code
}

// countStatuses tallies the status codes returned by a burst.
func countStatuses(codes []int) (allowed, limited, other int) {
	for _, code := range codes {
		switch code {
		case http.StatusOK:
			allowed++
		case http.StatusTooManyRequests:
			limited++
		default:
			other++
		}
	}

	return allowed, limited, other
}

// TestRateLimitRuleRecordModeConcurrentIsolation is the acceptance scenario
// from the task: two authenticated users sharing one NAT IP and one guest,
// all firing concurrent requests at a record-keyed rule. Each identity must
// get its own quota; the hot identity receives 429 while the others keep
// receiving 200.
func TestRateLimitRuleRecordModeConcurrentIsolation(t *testing.T) {
	t.Parallel()

	const maxRequests = 5
	const burstPerIdentity = 24

	f := newRecordRLFixture(t, core.RateLimitRule{
		Label:       "/rate/record-isolation",
		Audience:    core.RateLimitRuleAudienceAll,
		KeyBy:       core.RateLimitRuleKeyByRecord,
		MaxRequests: maxRequests,
		Duration:    60, // long window so the whole burst stays in one window
	}, "/rate/record-isolation")

	identities := []struct {
		name  string
		token string
	}{
		{"userA (same NAT IP)", f.tokenA},
		{"userB (same NAT IP)", f.tokenB},
		{"guest (same NAT IP)", ""},
	}

	results := make([][]int, len(identities))
	var wg sync.WaitGroup
	start := make(chan struct{})

	for i, identity := range identities {
		results[i] = make([]int, burstPerIdentity)

		for j := 0; j < burstPerIdentity; j++ {
			wg.Add(1)

			go func(i, j int, token string) {
				defer wg.Done()

				<-start // release every goroutine at once for a real concurrent burst

				// Each goroutine uses its own recorder/request; the fixture
				// helper only touches the safe-to-concurrently-use router/app.
				rec := httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodGet, f.path, nil)
				req.RemoteAddr = recordRLNATIP
				if token != "" {
					req.Header.Set("Authorization", token)
				}

				f.mux.ServeHTTP(rec, req)
				results[i][j] = rec.Code
			}(i, j, identity.token)
		}
	}

	close(start)
	wg.Wait()

	for i, identity := range identities {
		allowed, limited, other := countStatuses(results[i])

		if other != 0 {
			t.Errorf("%s: expected only 200/429 responses, got %d unexpected status code(s); codes=%v",
				identity.name, other, results[i])
		}

		if allowed != maxRequests {
			t.Errorf("%s: expected exactly %d allowed (200) requests under concurrency, got %d; codes=%v",
				identity.name, maxRequests, allowed, results[i])
		}

		expectedLimited := burstPerIdentity - maxRequests
		if limited != expectedLimited {
			t.Errorf("%s: expected exactly %d rate-limited (429) requests, got %d; codes=%v",
				identity.name, expectedLimited, limited, results[i])
		}

		t.Logf("%s: %d x 200, %d x 429 (of %d concurrent requests)",
			identity.name, allowed, limited, burstPerIdentity)
	}
}

// TestRateLimitRuleRecordModeSequentialIsolation reproduces the NAT problem
// deterministically without concurrency: exhausting user A's per-record quota
// must not affect user B or the guest behind the same IP, and vice versa.
func TestRateLimitRuleRecordModeSequentialIsolation(t *testing.T) {
	t.Parallel()

	const maxRequests = 3

	f := newRecordRLFixture(t, core.RateLimitRule{
		Label:       "/rate/record-sequential",
		KeyBy:       core.RateLimitRuleKeyByRecord,
		MaxRequests: maxRequests,
		Duration:    60,
	}, "/rate/record-sequential")

	// user A burns its own record quota
	for i := 0; i < maxRequests; i++ {
		if code := f.do(f.tokenA, nil); code != http.StatusOK {
			t.Fatalf("userA request #%d: expected 200, got %d", i+1, code)
		}
	}
	if code := f.do(f.tokenA, nil); code != http.StatusTooManyRequests {
		t.Fatalf("userA overflow: expected 429, got %d", code)
	}

	// user B, same IP, must still have its full independent quota
	for i := 0; i < maxRequests; i++ {
		if code := f.do(f.tokenB, nil); code != http.StatusOK {
			t.Fatalf("userB request #%d after userA exhaustion: expected 200 (isolated record bucket), got %d", i+1, code)
		}
	}
	if code := f.do(f.tokenB, nil); code != http.StatusTooManyRequests {
		t.Fatalf("userB overflow: expected 429, got %d", code)
	}

	// guest, same IP, uses the trusted-IP namespace bucket which is separate
	// from every record bucket and therefore also unaffected
	for i := 0; i < maxRequests; i++ {
		if code := f.do("", nil); code != http.StatusOK {
			t.Fatalf("guest request #%d after auth users exhaustion: expected 200 (IP bucket), got %d", i+1, code)
		}
	}
	if code := f.do("", nil); code != http.StatusTooManyRequests {
		t.Fatalf("guest overflow: expected 429, got %d", code)
	}

	// user A remains limited by its own exhausted bucket
	if code := f.do(f.tokenA, nil); code != http.StatusTooManyRequests {
		t.Fatalf("userA should still be 429 after the other identities used their quotas, got %d", code)
	}
}

// TestRateLimitRuleRecordModeIgnoresForgedIdentityHeaders verifies that the
// record identity comes from the validated auth token only: headers claiming
// another record cannot redirect the counter into that record's bucket.
func TestRateLimitRuleRecordModeIgnoresForgedIdentityHeaders(t *testing.T) {
	t.Parallel()

	const maxRequests = 2

	f := newRecordRLFixture(t, core.RateLimitRule{
		Label:       "/rate/record-forge",
		KeyBy:       core.RateLimitRuleKeyByRecord,
		MaxRequests: maxRequests,
		Duration:    60,
	}, "/rate/record-forge")

	// user A sends all its requests with forged headers pointing at user B
	// (and arbitrary other identity-looking headers). They must still be
	// counted against A's authenticated record.
	for i := 0; i < maxRequests; i++ {
		if code := f.do(f.tokenA, recordRLForgedHeaders); code != http.StatusOK {
			t.Fatalf("userA forged request #%d: expected 200, got %d", i+1, code)
		}
	}
	if code := f.do(f.tokenA, recordRLForgedHeaders); code != http.StatusTooManyRequests {
		t.Fatalf("userA forged overflow: expected 429 counted against A, got %d", code)
	}

	// user B's bucket must be completely untouched by the forged traffic
	if code := f.do(f.tokenB, nil); code != http.StatusOK {
		t.Fatalf("userB request after forged userA traffic: expected 200 because forged headers must not borrow B's quota, got %d", code)
	}
	if code := f.do(f.tokenB, nil); code != http.StatusOK {
		t.Fatalf("userB second request: expected 200 with its own fresh quota, got %d", code)
	}
	if code := f.do(f.tokenB, nil); code != http.StatusTooManyRequests {
		t.Fatalf("userB overflow: expected 429 after its own 2 requests, got %d", code)
	}
}

// TestRateLimitRuleRecordModeAnonymousCannotBorrowUserQuota guarantees that
// anonymous requests (including requests carrying a bogus Authorization
// header or forged identity headers) are always counted by trusted IP and can
// never consume an authenticated record's quota.
func TestRateLimitRuleRecordModeAnonymousCannotBorrowUserQuota(t *testing.T) {
	t.Parallel()

	const maxRequests = 1

	f := newRecordRLFixture(t, core.RateLimitRule{
		Label:       "/rate/record-anon",
		KeyBy:       core.RateLimitRuleKeyByRecord,
		MaxRequests: maxRequests,
		Duration:    60,
	}, "/rate/record-anon")

	// exhaust user A's record bucket
	if code := f.do(f.tokenA, nil); code != http.StatusOK {
		t.Fatalf("userA first request: expected 200, got %d", code)
	}
	if code := f.do(f.tokenA, nil); code != http.StatusTooManyRequests {
		t.Fatalf("userA second request: expected 429, got %d", code)
	}

	// Anonymous traffic with forged identity headers and an invalid token must
	// use the guest IP bucket, which is independent of A's exhausted record.
	guestHeaders := map[string]string{}
	for k, v := range recordRLForgedHeaders {
		guestHeaders[k] = v
	}
	guestHeaders["Authorization"] = "Bearer not-a-valid-auth-token"

	if code := f.do("", guestHeaders); code != http.StatusOK {
		t.Fatalf("anonymous request while userA bucket exhausted: expected 200 (guest IP quota, no borrowing), got %d", code)
	}
	if code := f.do("", guestHeaders); code != http.StatusTooManyRequests {
		t.Fatalf("anonymous second request: expected 429 from the guest IP bucket itself, got %d", code)
	}

	// user B is unaffected as well
	if code := f.do(f.tokenB, nil); code != http.StatusOK {
		t.Fatalf("userB request after anonymous traffic: expected 200, got %d", code)
	}
}

// TestRateLimitRuleIPModeDefaultKeepsSharedNATBehavior locks the legacy
// behavior: without KeyBy (or with explicit KeyBy "ip") every identity behind
// the same trusted IP shares one bucket, so a hot user exhausts the quota for
// the other users and guests on the same NAT segment.
func TestRateLimitRuleIPModeDefaultKeepsSharedNATBehavior(t *testing.T) {
	t.Parallel()

	for _, keyBy := range []string{"", core.RateLimitRuleKeyByIP} {
		keyBy := keyBy
		t.Run("keyBy="+keyBy, func(t *testing.T) {
			t.Parallel()

			label := "/rate/ip-default-" + keyBy
			if keyBy == "" {
				label = "/rate/ip-default-empty"
			}

			f := newRecordRLFixture(t, core.RateLimitRule{
				Label:       label,
				KeyBy:       keyBy,
				MaxRequests: 2,
				Duration:    60,
			}, label)

			// user A consumes the shared IP quota
			if code := f.do(f.tokenA, nil); code != http.StatusOK {
				t.Fatalf("userA #1: expected 200, got %d", code)
			}
			if code := f.do(f.tokenA, nil); code != http.StatusOK {
				t.Fatalf("userA #2: expected 200, got %d", code)
			}
			if code := f.do(f.tokenA, nil); code != http.StatusTooManyRequests {
				t.Fatalf("userA #3: expected 429, got %d", code)
			}

			// user B behind the same IP shares the bucket -> also 429
			if code := f.do(f.tokenB, nil); code != http.StatusTooManyRequests {
				t.Fatalf("userB sharing NAT IP under default IP mode: expected 429 (legacy shared quota), got %d", code)
			}

			// guest behind the same IP shares the bucket too
			if code := f.do("", nil); code != http.StatusTooManyRequests {
				t.Fatalf("guest sharing NAT IP under default IP mode: expected 429 (legacy shared quota), got %d", code)
			}
		})
	}
}

// TestRateLimitRuleRecordModeReloadResetsBuckets verifies that persisting new
// settings (which triggers the settings reload hook used by the admin API)
// destroys the in-memory buckets and that rate limiting keeps working with
// fresh quotas afterwards, across multiple reload cycles.
func TestRateLimitRuleRecordModeReloadResetsBuckets(t *testing.T) {
	t.Parallel()

	f := newRecordRLFixture(t, core.RateLimitRule{
		Label:       "/rate/record-reload",
		KeyBy:       core.RateLimitRuleKeyByRecord,
		MaxRequests: 1,
		Duration:    60,
	}, "/rate/record-reload")

	for cycle := 0; cycle < 2; cycle++ {
		if code := f.do(f.tokenA, nil); code != http.StatusOK {
			t.Fatalf("reload cycle %d: first request expected 200, got %d", cycle, code)
		}
		if code := f.do(f.tokenA, nil); code != http.StatusTooManyRequests {
			t.Fatalf("reload cycle %d: second request expected 429, got %d", cycle, code)
		}

		// Persist the current settings exactly like the settings PATCH handler
		// does; the after-save hook reloads settings and resets rate limiters.
		if err := f.app.Save(f.app.Settings()); err != nil {
			t.Fatalf("reload cycle %d: failed to save settings: %v", cycle, err)
		}
	}

	// after the final reload the bucket must be fresh again
	if code := f.do(f.tokenA, nil); code != http.StatusOK {
		t.Fatalf("request after final reload: expected 200 (buckets reset by reload), got %d", code)
	}
	if code := f.do(f.tokenA, nil); code != http.StatusTooManyRequests {
		t.Fatalf("overflow after final reload: expected 429, got %d", code)
	}
}

// TestRateLimitRuleKeyBySettingsAPIRoundTrip drives the real admin settings
// PATCH endpoint with a keyBy:"record" rule and verifies that the persisted
// configuration is accepted, reloaded and enforced end to end.
func TestRateLimitRuleKeyBySettingsAPIRoundTrip(t *testing.T) {
	t.Parallel()

	app, err := tests.NewTestApp()
	if err != nil {
		t.Fatalf("Failed to create test app: %v", err)
	}
	t.Cleanup(app.Cleanup)

	app.Settings().Logs.MaxDays = 0
	app.Settings().RateLimits.Enabled = false

	pbRouter, err := apis.NewRouter(app)
	if err != nil {
		t.Fatalf("Failed to create router: %v", err)
	}

	const path = "/rate/settings-e2e"
	pbRouter.GET(path, func(e *core.RequestEvent) error {
		return e.String(http.StatusOK, "ok")
	})

	mux, err := pbRouter.BuildMux()
	if err != nil {
		t.Fatalf("Failed to build mux: %v", err)
	}

	superuser, err := app.FindAuthRecordByEmail(core.CollectionNameSuperusers, "test@example.com")
	if err != nil {
		t.Fatalf("Failed to load superuser: %v", err)
	}
	superToken, err := superuser.NewAuthToken()
	if err != nil {
		t.Fatalf("Failed to mint superuser token: %v", err)
	}

	// PATCH the rate limits config through the real settings API.
	patchBody := `{
		"rateLimits": {
			"enabled": true,
			"rules": [
				{
					"label": "/rate/settings-e2e",
					"audience": "",
					"keyBy": "record",
					"maxRequests": 1,
					"duration": 60
				}
			],
			"excludedIPs": []
		}
	}`

	patchReq := httptest.NewRequest(http.MethodPatch, "/api/settings", strings.NewReader(patchBody))
	patchReq.Header.Set("Content-Type", "application/json")
	patchReq.Header.Set("Authorization", superToken)
	patchRec := httptest.NewRecorder()
	mux.ServeHTTP(patchRec, patchReq)

	if patchRec.Code != http.StatusOK {
		t.Fatalf("PATCH /api/settings expected 200, got %d; body=%s", patchRec.Code, patchRec.Body.String())
	}

	// the reloaded in-memory settings must carry the new mode
	rules := app.Settings().RateLimits.Rules
	if len(rules) != 1 {
		t.Fatalf("Expected exactly 1 rate limit rule after PATCH, got %d: %+v", len(rules), rules)
	}
	if rules[0].KeyBy != core.RateLimitRuleKeyByRecord {
		t.Fatalf("Expected rule keyBy=%q, got %q", core.RateLimitRuleKeyByRecord, rules[0].KeyBy)
	}

	// a regular user must now be limited per record via the API-configured rule
	userA, err := app.FindAuthRecordByEmail("users", "test@example.com")
	if err != nil {
		t.Fatalf("Failed to load user A: %v", err)
	}
	tokenA, err := userA.NewAuthToken()
	if err != nil {
		t.Fatalf("Failed to mint user A token: %v", err)
	}

	doPath := func(token string) int {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.RemoteAddr = recordRLNATIP
		if token != "" {
			req.Header.Set("Authorization", token)
		}
		mux.ServeHTTP(rec, req)
		return rec.Code
	}

	if code := doPath(tokenA); code != http.StatusOK {
		t.Fatalf("user A first request after API config: expected 200, got %d", code)
	}
	if code := doPath(tokenA); code != http.StatusTooManyRequests {
		t.Fatalf("user A second request after API config: expected 429 (record mode enforced), got %d", code)
	}

	// guest behind the same IP gets its own IP bucket (max 1 as configured)
	if code := doPath(""); code != http.StatusOK {
		t.Fatalf("guest first request after API config: expected 200, got %d", code)
	}
	if code := doPath(""); code != http.StatusTooManyRequests {
		t.Fatalf("guest second request after API config: expected 429 from IP bucket, got %d", code)
	}
}

// TestRateLimitRuleKeyByValidation checks the config contract for the new
// optional mode.
func TestRateLimitRuleKeyByValidation(t *testing.T) {
	t.Parallel()

	scenarios := []struct {
		name    string
		keyBy   string
		wantErr bool
	}{
		{"empty defaults to IP", "", false},
		{"explicit ip", core.RateLimitRuleKeyByIP, false},
		{"record mode", core.RateLimitRuleKeyByRecord, false},
		{"unknown mode rejected", "header", true},
		{"unknown mode rejected (user)", "user", true},
	}

	for _, s := range scenarios {
		s := s
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()

			rule := core.RateLimitRule{
				Label:       "/rate/validation",
				MaxRequests: 1,
				Duration:    1,
				KeyBy:       s.keyBy,
			}

			err := rule.Validate()
			if s.wantErr && err == nil {
				t.Fatalf("Expected validation error for keyBy=%q, got nil", s.keyBy)
			}
			if !s.wantErr && err != nil {
				t.Fatalf("Expected no validation error for keyBy=%q, got %v", s.keyBy, err)
			}
		})
	}
}
