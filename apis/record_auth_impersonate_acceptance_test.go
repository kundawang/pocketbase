package apis_test

import (
	"encoding/json/v2"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pocketbase/pocketbase/apis"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tests"
	"github.com/pocketbase/pocketbase/tools/security"
	"github.com/spf13/cast"
)

// note: hardcoded superuser auth token from the tests/data/data.db fixture
const testImpersonateSuperuserToken = "eyJhbGciOiJIUzI1NiJ9.eyJpZCI6InN5d2JoZWNuaDQ2cmhtMCIsInR5cGUiOiJhdXRoIiwiY29sbGVjdGlvbklkIjoicGJjXzMxNDI2MzU4MjMiLCJleHAiOjI1MjQ2MDQ0NjEsInJlZnJlc2hhYmxlIjp0cnVlfQ.UXgO3j-0BumcugrFjbd7j0M4MQvbrLggLlcu_YNGjoY"

// maxImpersonateDurationTestValue mirrors the apis maxImpersonateDuration
// constant (in seconds).
const maxImpersonateDurationTestValue int64 = 94670856 // ~3y

// TestRecordAuthImpersonateDurationBoundaries verifies that:
//   - out of range and int64 overflowed durations are rejected with 400;
//   - duration=0 still falls back to the collection auth token duration;
//   - for valid durations the returned "expiresAt" matches the JWT "exp" claim;
//   - the issued token is non-refreshable (so it can't outlive its custom duration);
//   - the token is accepted right before its expiration and rejected right after it.
func TestRecordAuthImpersonateDurationBoundaries(t *testing.T) {
	// note: the test app is initialized outside of the synctest bubble to avoid
	// deadlocks with the app background tickers (see the other synctest based tests)
	app, err := tests.NewTestApp()
	if err != nil {
		t.Fatal(err)
	}
	defer app.Cleanup()

	// disable the rate limit middleware to avoid interference between subtests
	app.Settings().RateLimits.Enabled = false
	if err := app.Save(app.Settings()); err != nil {
		t.Fatal(err)
	}

	usersCollection, err := app.FindCollectionByNameOrId("users")
	if err != nil {
		t.Fatal(err)
	}
	// users collection default auth token duration (used for duration=0)
	defaultDuration := usersCollection.AuthToken.Duration

	pbRouter, err := apis.NewRouter(app)
	if err != nil {
		t.Fatal(err)
	}
	mux, err := pbRouter.BuildMux()
	if err != nil {
		t.Fatal(err)
	}

	type scenario struct {
		name           string
		body           string
		expectedStatus int
		// expected issued token duration in seconds
		expectedDuration int64
	}

	scenarios := []scenario{
		{
			name:             "missing duration (zero value)",
			body:             `{}`,
			expectedStatus:   http.StatusOK,
			expectedDuration: defaultDuration,
		},
		{
			name:             "zero duration fallback",
			body:             `{"duration":0}`,
			expectedStatus:   http.StatusOK,
			expectedDuration: defaultDuration,
		},
		{
			name:             "min valid duration",
			body:             `{"duration":1}`,
			expectedStatus:   http.StatusOK,
			expectedDuration: 1,
		},
		{
			name:             "max valid duration",
			body:             fmt.Sprintf(`{"duration":%d}`, maxImpersonateDurationTestValue),
			expectedStatus:   http.StatusOK,
			expectedDuration: maxImpersonateDurationTestValue,
		},
		{
			name:             "negative duration",
			body:             `{"duration":-1}`,
			expectedStatus:   http.StatusBadRequest,
			expectedDuration: 0,
		},
		{
			name:             "over the max duration",
			body:             fmt.Sprintf(`{"duration":%d}`, maxImpersonateDurationTestValue+1),
			expectedStatus:   http.StatusBadRequest,
			expectedDuration: 0,
		},
		{
			name:             "int64 overflowed seconds (MaxInt64)",
			body:             fmt.Sprintf(`{"duration":%d}`, math.MaxInt64),
			expectedStatus:   http.StatusBadRequest,
			expectedDuration: 0,
		},
		{
			name:             "int64 overflowed seconds (MaxInt64/1e9)",
			body:             fmt.Sprintf(`{"duration":%d}`, math.MaxInt64/int64(time.Second)),
			expectedStatus:   http.StatusBadRequest,
			expectedDuration: 0,
		},
	}

	for _, s := range scenarios {
		t.Run(s.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rec, result := impersonateRequest(t, mux, s.body)

				if rec.Code != s.expectedStatus {
					t.Fatalf("Expected status %d, got %d:\n%s", s.expectedStatus, rec.Code, rec.Body.String())
				}

				if s.expectedStatus != http.StatusOK {
					// expects a "duration" field validation error
					if !strings.Contains(rec.Body.String(), `"duration":{`) {
						t.Fatalf("Expected duration validation error, got:\n%s", rec.Body.String())
					}
					return
				}

				if result.Token == "" {
					t.Fatal("Missing token in response")
				}
				if result.ExpiresAt == "" {
					t.Fatal("Missing expiresAt in response")
				}

				expiresAt, err := parseAppDateTime(result.ExpiresAt)
				if err != nil {
					t.Fatalf("Failed to parse expiresAt %q: %v", result.ExpiresAt, err)
				}

				claims, err := security.ParseUnverifiedJWT(result.Token)
				if err != nil {
					t.Fatalf("Failed to parse token claims: %v", err)
				}

				exp := cast.ToInt64(claims["exp"])

				// the returned expiration must always match the token "exp" claim
				if expiresAt.Unix() != exp {
					t.Fatalf("Expected expiresAt %d to match token exp claim %d", expiresAt.Unix(), exp)
				}

				// the token must be non-refreshable so its lifetime can't be extended
				if claims[core.TokenClaimRefreshable] != false {
					t.Fatalf("Expected non-refreshable impersonate token, got %v", claims[core.TokenClaimRefreshable])
				}

				// the exp must be within 1s of the requested duration
				// (note: 1s tolerance for the exp seconds truncation)
				expectedExp := time.Now().Add(time.Duration(s.expectedDuration) * time.Second).Unix()
				if exp < expectedExp-1 || exp > expectedExp+1 {
					t.Fatalf("Expected exp claim ~%d (±1s) for %s, got %d", expectedExp, s.name, exp)
				}

				// the token must be accepted right before its expiration
				if remaining := time.Until(time.Unix(exp-1, 0)); remaining > 0 {
					synctest.Sleep(remaining)
				}
				if _, err := app.FindAuthRecordByToken(result.Token, core.TokenTypeAuth); err != nil {
					t.Fatalf("Expected token to be valid before its exp %d (now %v): %v", exp, time.Now(), err)
				}

				// ...and rejected once the clock reaches/passes the expiration
				if remaining := time.Until(time.Unix(exp+1, 0)); remaining > 0 {
					synctest.Sleep(remaining)
				}
				if _, err := app.FindAuthRecordByToken(result.Token, core.TokenTypeAuth); err == nil {
					t.Fatalf("Expected token to be rejected after its exp %d (now %v)", exp, time.Now())
				}
			})
		})
	}
}

// TestRecordAuthImpersonateExpirationConsistency verifies the signing/expiration
// consistency for multiple explicit durations using a controlled fake clock,
// checking that the token validity boundary always matches the returned
// "expiresAt" value.
func TestRecordAuthImpersonateExpirationConsistency(t *testing.T) {
	app, err := tests.NewTestApp()
	if err != nil {
		t.Fatal(err)
	}
	defer app.Cleanup()

	// disable the rate limit middleware to avoid interference between subtests
	app.Settings().RateLimits.Enabled = false
	if err := app.Save(app.Settings()); err != nil {
		t.Fatal(err)
	}

	pbRouter, err := apis.NewRouter(app)
	if err != nil {
		t.Fatal(err)
	}
	mux, err := pbRouter.BuildMux()
	if err != nil {
		t.Fatal(err)
	}

	durations := []int64{1, 2, 3, 60, 3600, maxImpersonateDurationTestValue}

	for _, duration := range durations {
		t.Run(fmt.Sprintf("%ds", duration), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				issuedAt := time.Now()

				rec, result := impersonateRequest(t, mux, fmt.Sprintf(`{"duration":%d}`, duration))
				if rec.Code != http.StatusOK {
					t.Fatalf("Expected status %d, got %d:\n%s", http.StatusOK, rec.Code, rec.Body.String())
				}

				expiresAt, err := parseAppDateTime(result.ExpiresAt)
				if err != nil {
					t.Fatalf("Failed to parse expiresAt %q: %v", result.ExpiresAt, err)
				}

				claims, err := security.ParseUnverifiedJWT(result.Token)
				if err != nil {
					t.Fatalf("Failed to parse token claims: %v", err)
				}

				exp := cast.ToInt64(claims["exp"])
				if expiresAt.Unix() != exp {
					t.Fatalf("Expected expiresAt %d to match exp claim %d", expiresAt.Unix(), exp)
				}

				// expiration must be exactly ~duration seconds after issuance
				expectedExp := issuedAt.Add(time.Duration(duration) * time.Second).Unix()
				if exp < expectedExp-1 || exp > expectedExp+1 {
					t.Fatalf("Expected exp claim ~%d (±1s), got %d", expectedExp, exp)
				}

				// still valid right before the expiration
				if remaining := time.Until(time.Unix(exp-1, 0)); remaining > 0 {
					synctest.Sleep(remaining)
				}
				if _, err := app.FindAuthRecordByToken(result.Token, core.TokenTypeAuth); err != nil {
					t.Fatalf("Expected token to be valid before its exp %d: %v", exp, err)
				}

				// rejected after the expiration
				if remaining := time.Until(time.Unix(exp+1, 0)); remaining > 0 {
					synctest.Sleep(remaining)
				}
				if _, err := app.FindAuthRecordByToken(result.Token, core.TokenTypeAuth); err == nil {
					t.Fatalf("Expected token to be rejected after its exp %d (now %v)", exp, time.Now())
				}
			})
		})
	}
}

// -------------------------------------------------------------------

type impersonateResult struct {
	Token     string `json:"token"`
	ExpiresAt string `json:"expiresAt"`
}

func impersonateRequest(t *testing.T, mux http.Handler, body string) (*httptest.ResponseRecorder, impersonateResult) {
	t.Helper()

	req := httptest.NewRequest(
		http.MethodPost,
		"/api/collections/users/impersonate/4q1xlclmfloku33",
		strings.NewReader(body),
	)
	req.Header.Set("content-type", "application/json")
	req.Header.Set("Authorization", testImpersonateSuperuserToken)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	var result impersonateResult
	if rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
			t.Fatalf("Failed to unmarshal impersonate response: %v", err)
		}
	}

	return rec, result
}

func parseAppDateTime(raw string) (time.Time, error) {
	t, err := time.Parse("2006-01-02 15:04:05.000Z", raw)
	if err != nil {
		return time.Time{}, err
	}
	return t.UTC(), nil
}
