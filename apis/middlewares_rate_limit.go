package apis

import (
	"errors"
	"net/netip"
	"sync"
	"time"

	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tools/hook"
	"github.com/pocketbase/pocketbase/tools/store"
)

const (
	DefaultRateLimitMiddlewareId       = "pbRateLimit"
	DefaultRateLimitMiddlewarePriority = -1000
)

const (
	rateLimitersStoreKey       = "__pbRateLimiters__"
	rateLimitersCronKey        = "__pbRateLimitersCleanup__"
	rateLimitersSettingsHookId = "__pbRateLimitersSettingsHook__"
	rateLimitersRecordHookId   = "__pbRateLimitersRecordDeleteHook__"
)

// Bucket key namespaces. The prefixes ensure that an IP-derived key can
// never collide with a record-derived one even if their raw values look
// alike, and make the two identity sources explicitly distinguishable.
const (
	rateLimitKeyNamespaceIP     = "ip:"
	rateLimitKeyNamespaceRecord = "rec:"
)

// rateLimit defines the global rate limit middleware.
//
// This middleware is registered by default for all routes.
func rateLimit() *hook.Handler[*core.RequestEvent] {
	return &hook.Handler[*core.RequestEvent]{
		Id:       DefaultRateLimitMiddlewareId,
		Priority: DefaultRateLimitMiddlewarePriority,
		Func: func(e *core.RequestEvent) error {
			if skipRateLimit(e) {
				return e.Next()
			}

			rule, ok := e.App.Settings().RateLimits.FindRateLimitRule(
				defaultRateLimitLabels(e),
				defaultRateLimitAudience(e)...,
			)
			if ok {
				err := checkRateLimit(e, rule.Label+rule.Audience, rule)
				if err != nil {
					return err
				}
			}

			return e.Next()
		},
	}
}

// collectionPathRateLimit defines a rate limit middleware for the internal collection handlers.
func collectionPathRateLimit(collectionPathParam string, baseTags ...string) *hook.Handler[*core.RequestEvent] {
	if collectionPathParam == "" {
		collectionPathParam = "collection"
	}

	return &hook.Handler[*core.RequestEvent]{
		Id:       DefaultRateLimitMiddlewareId,
		Priority: DefaultRateLimitMiddlewarePriority,
		Func: func(e *core.RequestEvent) error {
			collection, err := e.App.FindCachedCollectionByNameOrId(e.Request.PathValue(collectionPathParam))
			if err != nil {
				return e.NotFoundError("Missing or invalid collection context.", err)
			}

			if err := checkCollectionRateLimit(e, collection, baseTags...); err != nil {
				return err
			}

			return e.Next()
		},
	}
}

// checkCollectionRateLimit checks whether the current request satisfy the
// rate limit configuration for the specific collection.
//
// Each baseTags entry will be prefixed with the collection name and its wildcard variant.
func checkCollectionRateLimit(e *core.RequestEvent, collection *core.Collection, baseTags ...string) error {
	if skipRateLimit(e) {
		return nil
	}

	labels := make([]string, 0, 2+len(baseTags)*2)

	rtId := collection.Id + e.Request.Pattern

	// add first the primary labels (aka. ["collectionName:action1", "collectionName:action2"])
	for _, baseTag := range baseTags {
		rtId += baseTag
		labels = append(labels, collection.Name+":"+baseTag)
	}

	// add the wildcard labels (aka. [..., "*:action1","*:action2", "*"])
	for _, baseTag := range baseTags {
		labels = append(labels, "*:"+baseTag)
	}
	labels = append(labels, defaultRateLimitLabels(e)...)

	rule, ok := e.App.Settings().RateLimits.FindRateLimitRule(labels, defaultRateLimitAudience(e)...)
	if ok {
		return checkRateLimit(e, rtId+rule.Audience, rule)
	}

	return nil
}

// isIPInList checks if the specified IP is in a list of other individual IPs or subnets.
func isIPInList(ipsOrSubnets []string, ip string) bool {
	if len(ipsOrSubnets) == 0 || ip == "" {
		return false
	}

	// normalize
	searchAddr, err := netip.ParseAddr(ip)
	if err != nil {
		return false
	}

	for _, item := range ipsOrSubnets {
		// subnet?
		prefix, err := netip.ParsePrefix(item)
		if err == nil {
			if prefix.Contains(searchAddr) {
				return true
			}
			continue
		}

		// individual ip?
		addr, err := netip.ParseAddr(item)
		if err == nil {
			if addr == searchAddr {
				return true
			}
			continue
		}
	}

	return false
}

// -------------------------------------------------------------------

// @todo consider exporting as helper?
func checkRateLimit(e *core.RequestEvent, rtId string, rule core.RateLimitRule) error {
	switch rule.Audience {
	case core.RateLimitRuleAudienceAll:
		// valid for both guest and regular users
	case core.RateLimitRuleAudienceGuest:
		if e.Auth != nil {
			return nil
		}
	case core.RateLimitRuleAudienceAuth:
		if e.Auth == nil {
			return nil
		}
	}

	rateLimiters := e.App.Store().GetOrSet(rateLimitersStoreKey, func() any {
		return initRateLimitersStore(e.App)
	}).(*store.Store[string, *rateLimiter])
	if rateLimiters == nil {
		e.App.Logger().Warn("Failed to retrieve app rate limiters store")
		return nil
	}

	rt := rateLimiters.GetOrSet(rtId, func() *rateLimiter {
		return newRateLimiter(rule.MaxRequests, rule.Duration, 1800)
	})
	if rt == nil {
		e.App.Logger().Warn("Failed to retrieve app rate limiter", "id", rtId)
		return nil
	}

	key, ok := rateLimitClientKey(e, rule)
	if !ok {
		e.App.Logger().Warn("Empty rate limit client key")
		return nil
	}

	if !rt.isAllowed(key) {
		return e.TooManyRequestsError("", errors.New("triggered rate limit rule: "+rule.String()))
	}

	return nil
}

// rateLimitClientKey resolves the per-client bucket key for the request
// according to the rule's KeyBy mode.
//
// In the default IP mode (KeyBy empty or "ip") the key is the trusted
// RealIP. In record mode (KeyBy "record") an authenticated request is keyed
// by the verified auth record's collection and id, while requests without a
// valid auth record (guests) fall back to the trusted IP.
//
// The record identity is taken exclusively from RequestEvent.Auth, which is
// populated by the auth-token middleware after validating the JWT against the
// stored record; any client-supplied identity header is ignored. The returned
// boolean is false when no stable identity can be resolved (the caller fails
// open with a warning, matching the historical empty-IP behavior).
func rateLimitClientKey(e *core.RequestEvent, rule core.RateLimitRule) (string, bool) {
	if rule.KeyBy == core.RateLimitRuleKeyByRecord && e.Auth != nil {
		collection := e.Auth.Collection()
		if collection == nil || collection.Id == "" || e.Auth.Id == "" {
			return "", false
		}

		return rateLimitRecordKey(collection.Id, e.Auth.Id), true
	}

	ip := e.RealIP()
	if ip == "" {
		return "", false
	}

	return rateLimitIPKey(ip), true
}

// rateLimitIPKey namespaces a trusted IP bucket key.
func rateLimitIPKey(ip string) string {
	return rateLimitKeyNamespaceIP + ip
}

// rateLimitRecordKey builds the namespaced collection+record identity key
// used by the per-record rate limit mode.
func rateLimitRecordKey(collectionId string, recordId string) string {
	return rateLimitKeyNamespaceRecord + collectionId + ":" + recordId
}

func skipRateLimit(e *core.RequestEvent) bool {
	return !e.App.Settings().RateLimits.Enabled ||
		e.HasSuperuserAuth() ||
		isIPInList(e.App.Settings().RateLimits.ExcludedIPs, e.RealIP())
}

var defaultAuthAudience = []string{core.RateLimitRuleAudienceAll, core.RateLimitRuleAudienceAuth}
var defaultGuestAudience = []string{core.RateLimitRuleAudienceAll, core.RateLimitRuleAudienceGuest}

func defaultRateLimitAudience(e *core.RequestEvent) []string {
	if e.Auth != nil {
		return defaultAuthAudience
	}

	return defaultGuestAudience
}

func defaultRateLimitLabels(e *core.RequestEvent) []string {
	return []string{e.Request.Method + " " + e.Request.URL.Path, e.Request.URL.Path}
}

func destroyRateLimitersStore(app core.App) {
	app.OnSettingsReload().Unbind(rateLimitersSettingsHookId)
	app.OnRecordAfterDeleteSuccess().Unbind(rateLimitersRecordHookId)
	app.Cron().Remove(rateLimitersCronKey)
	app.Store().Remove(rateLimitersStoreKey)
}

func initRateLimitersStore(app core.App) *store.Store[string, *rateLimiter] {
	app.Cron().Add(rateLimitersCronKey, "2 * * * *", func() { // offset a little since too many cleanup tasks execute at 00
		limitersStore, ok := app.Store().Get(rateLimitersStoreKey).(*store.Store[string, *rateLimiter])
		if !ok {
			return
		}
		limiters := limitersStore.GetAll()
		for _, limiter := range limiters {
			limiter.clean()
		}
	})

	// Actively drop the buckets of a deleted auth record so that account
	// removal does not leave its per-record buckets in memory until the
	// periodic cleanup runs. The cleanup cron remains the safety net for
	// every other stale key (e.g. records removed outside the hook chain).
	app.OnRecordAfterDeleteSuccess().Bind(&hook.Handler[*core.RecordEvent]{
		Id: rateLimitersRecordHookId,
		Func: func(e *core.RecordEvent) error {
			if err := e.Next(); err != nil {
				return err
			}

			purgeRateLimitRecordBuckets(e.App, e.Record)

			return nil
		},
	})

	app.OnSettingsReload().Bind(&hook.Handler[*core.SettingsReloadEvent]{
		Id: rateLimitersSettingsHookId,
		Func: func(e *core.SettingsReloadEvent) error {
			err := e.Next()
			if err != nil {
				return err
			}

			// reset
			destroyRateLimitersStore(e.App)

			return nil
		},
	})

	return store.New[string, *rateLimiter](nil)
}

// purgeRateLimitRecordBuckets removes the collection+record bucket key of
// the deleted record from every rate limiter of the current store.
//
// It is safe to call when the rate limiter store has not been initialized
// yet or was already destroyed by a settings reload.
func purgeRateLimitRecordBuckets(app core.App, record *core.Record) {
	if record == nil {
		return
	}

	collection := record.Collection()
	if collection == nil || collection.Id == "" || record.Id == "" {
		return
	}

	limitersStore, ok := app.Store().Get(rateLimitersStoreKey).(*store.Store[string, *rateLimiter])
	if !ok || limitersStore == nil {
		return
	}

	key := rateLimitRecordKey(collection.Id, record.Id)

	for _, limiter := range limitersStore.GetAll() {
		limiter.deleteClient(key)
	}
}

func newRateLimiter(maxAllowed int, intervalInSec int64, minDeleteIntervalInSec int64) *rateLimiter {
	return &rateLimiter{
		maxAllowed:        maxAllowed,
		interval:          intervalInSec,
		minDeleteInterval: minDeleteIntervalInSec,
		clients:           map[string]*rateClient{},
	}
}

type rateLimiter struct {
	clients map[string]*rateClient

	maxAllowed        int
	interval          int64
	minDeleteInterval int64
	totalDeleted      int64

	sync.RWMutex
}

//nolint:unused
func (rt *rateLimiter) getClient(key string) (*rateClient, bool) {
	rt.RLock()
	client, ok := rt.clients[key]
	rt.RUnlock()

	return client, ok
}

// deleteClient removes the bucket for the specified key.
//
// It is used to eagerly discard buckets of deleted auth records.
func (rt *rateLimiter) deleteClient(key string) bool {
	rt.Lock()
	defer rt.Unlock()

	if _, ok := rt.clients[key]; !ok {
		return false
	}

	delete(rt.clients, key)
	return true
}

func (rt *rateLimiter) isAllowed(key string) bool {
	// lock only reads to minimize locks contention
	rt.RLock()
	client, ok := rt.clients[key]
	rt.RUnlock()

	if !ok {
		rt.Lock()
		// check again in case the client was added by another request
		client, ok = rt.clients[key]
		if !ok {
			client = newRateClient(rt.maxAllowed, rt.interval)
			rt.clients[key] = client
		}
		rt.Unlock()
	}

	return client.consume()
}

func (rt *rateLimiter) clean() {
	rt.Lock()
	defer rt.Unlock()

	nowUnix := time.Now().Unix()

	for k, client := range rt.clients {
		if client.hasExpired(nowUnix, rt.minDeleteInterval) {
			delete(rt.clients, k)
			rt.totalDeleted++
		}
	}

	// "shrink" the map if too may items were deleted
	//
	// @todo remove after https://github.com/golang/go/issues/20135
	if rt.totalDeleted >= 300 {
		shrunk := make(map[string]*rateClient, len(rt.clients))
		for k, v := range rt.clients {
			shrunk[k] = v
		}
		rt.clients = shrunk
		rt.totalDeleted = 0
	}
}

func newRateClient(maxAllowed int, intervalInSec int64) *rateClient {
	return &rateClient{
		maxAllowed: maxAllowed,
		interval:   intervalInSec,
	}
}

// @todo evaluate swiching to sliding window with approximation counter similar to Cloudflare.
//
// rateClient implements fixed window rate limit strategy.
type rateClient struct {
	// use plain Mutex instead of RWMutex since the operations are expected
	// to be mostly writes (e.g. consume()) and it should perform better
	sync.Mutex

	maxAllowed int   // the max allowed tokens per interval
	available  int   // the total available tokens
	start      int64 // the start time of the current window
	interval   int64 // in seconds
}

// hasExpired checks whether it has been at least minElapsed seconds after the last active window.
// (usually used to perform periodic cleanup of staled instances).
func (l *rateClient) hasExpired(relativeNow int64, minElapsed int64) bool {
	l.Lock()
	defer l.Unlock()

	return relativeNow-(l.start+l.interval) > minElapsed
}

// consume decreases the current allowance with 1 (if not exhausted already).
//
// It returns false if the allowance has been already exhausted and the user
// has to wait until it resets back to its maxAllowed value.
func (l *rateClient) consume() bool {
	l.Lock()
	defer l.Unlock()

	nowUnix := time.Now().Unix()

	// reset
	if nowUnix-l.start >= l.interval {
		l.available = l.maxAllowed
		l.start = nowUnix
	}

	if l.available > 0 {
		l.available--
		return true
	}

	return false
}
