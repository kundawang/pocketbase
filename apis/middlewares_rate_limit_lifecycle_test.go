package apis

import (
	"fmt"
	"io/fs"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tools/store"

	_ "github.com/pocketbase/pocketbase/migrations"
)

// copyTestDataDir clones the repository tests/data directory into a temp dir
// so that the internal (package apis) lifecycle tests can boot a real app
// without importing the external tests helper package (which would create an
// import cycle because tests imports apis).
func copyRateLimitTestData(t *testing.T) string {
	t.Helper()

	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("Failed to locate current test file")
	}

	src := filepath.Clean(filepath.Join(filepath.Dir(thisFile), "..", "tests", "data"))
	dst := t.TempDir()

	err := filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}

		target := filepath.Join(dst, rel)

		if d.IsDir() {
			return os.MkdirAll(target, os.ModePerm)
		}

		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}

		if err := os.MkdirAll(filepath.Dir(target), os.ModePerm); err != nil {
			return err
		}

		return os.WriteFile(target, data, 0o644)
	})
	if err != nil {
		t.Fatalf("Failed to clone test data dir: %v", err)
	}

	return dst
}

func newRateLimitLifecycleApp(t *testing.T) *core.BaseApp {
	t.Helper()

	dataDir := copyRateLimitTestData(t)

	app := core.NewBaseApp(core.BaseAppConfig{
		DataDir:       dataDir,
		EncryptionEnv: "pb_test_env",
	})

	if err := app.Bootstrap(); err != nil {
		t.Fatalf("Failed to bootstrap test app: %v", err)
	}

	if _, err := app.DB().NewQuery("Select 1").Execute(); err != nil {
		t.Fatalf("Test app DB ping failed: %v", err)
	}

	t.Cleanup(func() {
		_ = app.ClearBootstrap()
		_ = os.RemoveAll(dataDir)
	})

	return app
}

// TestRateLimitClientKeyResolution verifies the identity key derivation and
// namespace separation for every KeyBy mode.
func TestRateLimitClientKeyResolution(t *testing.T) {
	t.Parallel()

	app := core.NewBaseApp(core.BaseAppConfig{})

	usersCol := &core.Collection{}
	usersCol.Id = "_pb_users_auth_"

	authRecord := core.NewRecord(usersCol)
	authRecord.Id = "recordabc12345"

	missingColRecord := core.NewRecord(&core.Collection{})
	missingColRecord.Id = "record-no-col"

	scenarios := []struct {
		name       string
		keyBy      string
		auth       *core.Record
		remoteAddr string
		want       string
		wantOK     bool
	}{
		{
			name:       "default (empty) uses namespaced trusted IP",
			keyBy:      "",
			auth:       nil,
			remoteAddr: "10.20.30.40:5555",
			want:       "ip:10.20.30.40",
			wantOK:     true,
		},
		{
			name:       "explicit ip uses namespaced trusted IP",
			keyBy:      core.RateLimitRuleKeyByIP,
			auth:       authRecord, // even with auth, IP mode ignores the record
			remoteAddr: "10.20.30.40:5555",
			want:       "ip:10.20.30.40",
			wantOK:     true,
		},
		{
			name:       "record mode with guest falls back to IP",
			keyBy:      core.RateLimitRuleKeyByRecord,
			auth:       nil,
			remoteAddr: "10.20.30.40:5555",
			want:       "ip:10.20.30.40",
			wantOK:     true,
		},
		{
			name:       "record mode with auth uses collection+record",
			keyBy:      core.RateLimitRuleKeyByRecord,
			auth:       authRecord,
			remoteAddr: "10.20.30.40:5555",
			want:       "rec:_pb_users_auth_:recordabc12345",
			wantOK:     true,
		},
		{
			name:       "record mode without resolvable collection identity fails",
			keyBy:      core.RateLimitRuleKeyByRecord,
			auth:       missingColRecord,
			remoteAddr: "10.20.30.40:5555",
			want:       "",
			wantOK:     false,
		},
		{
			name:       "unparseable remote address keeps the legacy sentinel key",
			keyBy:      "",
			auth:       nil,
			remoteAddr: "", // httptest default is overridden; RemoteIP renders "invalid IP"
			want:       "ip:invalid IP",
			wantOK:     true,
		},
	}

	for _, s := range scenarios {
		s := s
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequest("GET", "/rate", nil)
			req.RemoteAddr = s.remoteAddr // explicitly override the httptest default
			// client-self-filled identity headers must never influence the key
			req.Header.Set("X-User-Id", "attacker-controlled")
			req.Header.Set("X-Record-Id", "attacker-controlled-record")

			e := &core.RequestEvent{App: app, Auth: s.auth}
			// RequestEvent embeds router.Event which carries the request; set it
			// through the exported field promoted from the embedded struct.
			e.Request = req

			key, ok := rateLimitClientKey(e, core.RateLimitRule{KeyBy: s.keyBy})

			if ok != s.wantOK {
				t.Fatalf("expected ok=%v, got ok=%v (key=%q)", s.wantOK, ok, key)
			}
			if key != s.want {
				t.Fatalf("expected key %q, got %q", s.want, key)
			}
		})
	}
}

// TestRateLimitRecordDeletePurgesBuckets exercises the account-deletion
// lifecycle: deleting an auth record eagerly removes its per-record bucket
// from every limiter, repeated create/delete cycles keep the map bounded, and
// a reload/destroy cycle re-initializes the store and the delete hook.
func TestRateLimitRecordDeletePurgesBuckets(t *testing.T) {
	t.Parallel()

	app := newRateLimitLifecycleApp(t)

	usersCol, err := app.FindCollectionByNameOrId("users")
	if err != nil {
		t.Fatalf("Failed to find users collection: %v", err)
	}

	userA, err := app.FindAuthRecordByEmail(usersCol.Name, "test@example.com")
	if err != nil {
		t.Fatalf("Failed to load seeded user A: %v", err)
	}

	userB := core.NewRecord(usersCol)
	userB.SetEmail("lifecycle-user-b@example.com")
	userB.SetPassword("lifecycle-test-password")
	if err := app.Save(userB); err != nil {
		t.Fatalf("Failed to create user B: %v", err)
	}
	userB, err = app.FindAuthRecordByEmail(usersCol.Name, "lifecycle-user-b@example.com")
	if err != nil {
		t.Fatalf("Failed to reload user B: %v", err)
	}

	rule := core.RateLimitRule{
		Label:       "/life/record",
		KeyBy:       core.RateLimitRuleKeyByRecord,
		MaxRequests: 10,
		Duration:    60,
	}
	const rtId = "lifecycle-rt"
	const sharedNAT = "198.51.100.7:41000"

	eventFor := func(auth *core.Record) *core.RequestEvent {
		req := httptest.NewRequest("GET", rule.Label, nil)
		req.RemoteAddr = sharedNAT

		e := &core.RequestEvent{
			App:  app,
			Auth: auth,
		}
		e.Request = req

		return e
	}

	// populate buckets for A, B and a guest behind the same IP
	if err := checkRateLimit(eventFor(userA), rtId, rule); err != nil {
		t.Fatalf("checkRateLimit(userA) unexpected error: %v", err)
	}
	if err := checkRateLimit(eventFor(userB), rtId, rule); err != nil {
		t.Fatalf("checkRateLimit(userB) unexpected error: %v", err)
	}
	if err := checkRateLimit(eventFor(nil), rtId, rule); err != nil {
		t.Fatalf("checkRateLimit(guest) unexpected error: %v", err)
	}

	rlStore := app.Store().Get(rateLimitersStoreKey).(*store.Store[string, *rateLimiter])
	rt := rlStore.Get(rtId)
	if rt == nil {
		t.Fatal("Expected rate limiter to be registered in the store")
	}

	keyA := rateLimitRecordKey(usersCol.Id, userA.Id)
	keyB := rateLimitRecordKey(usersCol.Id, userB.Id)
	keyGuest := rateLimitIPKey("198.51.100.7")

	assertClientKeys := func(t *testing.T, want map[string]bool) {
		t.Helper()

		rt.RLock()
		keys := make(map[string]bool, len(rt.clients))
		for k := range rt.clients {
			keys[k] = true
		}
		rt.RUnlock()

		if len(keys) != len(want) {
			t.Fatalf("Expected %d bucket keys %v, got %d %v", len(want), want, len(keys), keys)
		}
		for k := range want {
			if !keys[k] {
				t.Fatalf("Expected bucket key %q to exist; current keys: %v", k, keys)
			}
		}
	}

	assertClientKeys(t, map[string]bool{keyA: true, keyB: true, keyGuest: true})

	// deleting user A must eagerly purge only A's record bucket
	if err := app.Delete(userA); err != nil {
		t.Fatalf("Failed to delete user A: %v", err)
	}

	assertClientKeys(t, map[string]bool{keyB: true, keyGuest: true})

	// repeated create + delete cycles must not leave buckets behind
	const cycles = 50
	for i := 0; i < cycles; i++ {
		victim := core.NewRecord(usersCol)
		victim.SetEmail(fmt.Sprintf("lifecycle-victim-%d@example.com", i))
		victim.SetPassword("lifecycle-test-password")
		if err := app.Save(victim); err != nil {
			t.Fatalf("cycle %d: failed to create victim: %v", i, err)
		}

		victimKey := rateLimitRecordKey(usersCol.Id, victim.Id)

		if err := checkRateLimit(eventFor(victim), rtId, rule); err != nil {
			t.Fatalf("cycle %d: checkRateLimit unexpected error: %v", i, err)
		}

		rt.RLock()
		_, exists := rt.clients[victimKey]
		rt.RUnlock()
		if !exists {
			t.Fatalf("cycle %d: expected victim bucket %q to exist after request", i, victimKey)
		}

		if err := app.Delete(victim); err != nil {
			t.Fatalf("cycle %d: failed to delete victim: %v", i, err)
		}

		rt.RLock()
		_, exists = rt.clients[victimKey]
		rt.RUnlock()
		if exists {
			t.Fatalf("cycle %d: victim bucket %q was not purged on account deletion", i, victimKey)
		}
	}

	// only B and the shared guest IP buckets remain -> no unbounded growth
	assertClientKeys(t, map[string]bool{keyB: true, keyGuest: true})

	// simulate the settings-reload reset exactly like the reload hook does
	destroyRateLimitersStore(app)

	if app.Store().Has(rateLimitersStoreKey) {
		t.Fatal("Rate limiters store should be removed after destroy (rule reload)")
	}

	// a request after reload re-initializes the store and hooks
	if err := checkRateLimit(eventFor(userB), rtId, rule); err != nil {
		t.Fatalf("checkRateLimit(userB) after reload unexpected error: %v", err)
	}

	rlStore2 := app.Store().Get(rateLimitersStoreKey).(*store.Store[string, *rateLimiter])
	rt2 := rlStore2.Get(rtId)
	if rt2 == rt {
		t.Fatal("Expected a fresh rate limiter instance after reload")
	}

	keyBAfterReload := rateLimitRecordKey(usersCol.Id, userB.Id)
	assertClientKeysOn(t, rt2, map[string]bool{keyBAfterReload: true})

	// the record-delete hook must be re-bound after the reload cycle and purge
	// B's bucket from the new generation of limiters
	if err := app.Delete(userB); err != nil {
		t.Fatalf("Failed to delete user B after reload: %v", err)
	}

	assertClientKeysOn(t, rt2, map[string]bool{})
}

func assertClientKeysOn(t *testing.T, rt *rateLimiter, want map[string]bool) {
	t.Helper()

	rt.RLock()
	defer rt.RUnlock()

	if len(rt.clients) != len(want) {
		keys := make([]string, 0, len(rt.clients))
		for k := range rt.clients {
			keys = append(keys, k)
		}
		t.Fatalf("Expected %d bucket keys %v, got %d %v", len(want), want, len(rt.clients), keys)
	}

	for k := range want {
		if _, ok := rt.clients[k]; !ok {
			t.Fatalf("Expected bucket key %q to exist; current keys: %v", k, rt.clients)
		}
	}
}

// TestRateLimitLimiterCleanupEvictsExpiredClients verifies the scheduled
// cleanup safety net: stale clients past their deletion margin are removed,
// while recently active ones are retained.
func TestRateLimitLimiterCleanupEvictsExpiredClients(t *testing.T) {
	t.Parallel()

	now := time.Now().Unix()

	// production-like parameters: 2s window, 1800s deletion margin
	rt := newRateLimiter(10, 2, 1800)

	staleOld := newRateClient(10, 2)
	staleOld.start = now - (2 + 1900) // window ended ~1900s ago > 1800s margin
	rt.clients["rec:old"] = staleOld

	staleRecent := newRateClient(10, 2)
	staleRecent.start = now - 100 // window ended ~98s ago, still inside margin
	rt.clients["rec:recent"] = staleRecent

	active := newRateClient(10, 2)
	rt.clients["ip:active"] = active
	if !active.consume() {
		t.Fatal("active client consume should succeed")
	}

	rt.clean()

	rt.RLock()
	defer rt.RUnlock()

	if _, ok := rt.clients["rec:old"]; ok {
		t.Fatal("Expected long-expired client to be removed by clean()")
	}
	if _, ok := rt.clients["rec:recent"]; !ok {
		t.Fatal("Expected recently stale client within deletion margin to be retained")
	}
	if _, ok := rt.clients["ip:active"]; !ok {
		t.Fatal("Expected active client to be retained")
	}
}
