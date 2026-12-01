package apis_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/apis"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tests"
)

// Same seeded superuser / regular-user JWTs as the other logs API scenarios
// (valid against the cloned tests/data fixture, exp far in the future).
const (
	logsCleanupSuperuserToken = "eyJhbGciOiJIUzI1NiJ9.eyJpZCI6InN5d2JoZWNuaDQ2cmhtMCIsInR5cGUiOiJhdXRoIiwiY29sbGVjdGlvbklkIjoicGJjXzMxNDI2MzU4MjMiLCJleHAiOjI1MjQ2MDQ0NjEsInJlZnJlc2hhYmxlIjp0cnVlfQ.UXgO3j-0BumcugrFjbd7j0M4MQvbrLggLlcu_YNGjoY"
	logsCleanupRegularToken   = "eyJhbGciOiJIUzI1NiJ9.eyJpZCI6IjRxMXhsY2xtZmxva3UzMyIsInR5cGUiOiJhdXRoIiwiY29sbGVjdGlvbklkIjoiX3BiX3VzZXJzX2F1dGhfIiwiZXhwIjoyNTI0NjA0NDYxLCJyZWZyZXNoYWJsZSI6dHJ1ZX0.ZT3F0Z3iM-xbGgSG3LEKiEzHrPHr8t8IuHLZGGNuxLo"
)

// -------------------------------------------------------------------
// Response shapes
// -------------------------------------------------------------------

type logsCleanupPreviewBody struct {
	Count     int     `json:"count"`
	Earliest  *string `json:"earliest"`
	Latest    *string `json:"latest"`
	BatchSize int     `json:"batchSize"`
}

type logsCleanupResultBody struct {
	Deleted   int `json:"deleted"`
	Batches   int `json:"batches"`
	BatchSize int `json:"batchSize"`
}

// -------------------------------------------------------------------
// HTTP test harness
// -------------------------------------------------------------------

func logsCleanupMux(t *testing.T) (*tests.TestApp, http.Handler) {
	t.Helper()

	app, err := tests.NewTestApp()
	if err != nil {
		t.Fatalf("Failed to create test app: %v", err)
	}
	t.Cleanup(func() { app.Cleanup() })

	router, err := apis.NewRouter(app)
	if err != nil {
		t.Fatalf("Failed to create router: %v", err)
	}

	serveEvent := new(core.ServeEvent)
	serveEvent.App = app
	serveEvent.Router = router

	var mux http.Handler
	err = app.OnServe().Trigger(serveEvent, func(e *core.ServeEvent) error {
		m, buildErr := e.Router.BuildMux()
		if buildErr != nil {
			return buildErr
		}
		mux = m
		return nil
	})
	if err != nil {
		t.Fatalf("Failed to trigger OnServe: %v", err)
	}
	if mux == nil {
		t.Fatal("Router mux was not built")
	}

	return app, mux
}

func logsCleanupDo(t *testing.T, mux http.Handler, method, target, token string, body any) *httptest.ResponseRecorder {
	t.Helper()

	var reader io.Reader
	if body != nil {
		switch v := body.(type) {
		case string:
			reader = strings.NewReader(v)
		case []byte:
			reader = bytes.NewReader(v)
		default:
			raw, err := json.Marshal(v)
			if err != nil {
				t.Fatalf("Failed to marshal request body: %v", err)
			}
			reader = bytes.NewReader(raw)
		}
	}

	req := httptest.NewRequest(method, target, reader)
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", token)
	}

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func logsCleanupDecode[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var dst T
	if err := json.Unmarshal(rec.Body.Bytes(), &dst); err != nil {
		t.Fatalf("Failed to decode response %q: %v", rec.Body.String(), err)
	}
	return dst
}

// -------------------------------------------------------------------
// Data helpers
// -------------------------------------------------------------------

type logsSeedRow struct {
	ID      string
	Level   int
	Message string
	Data    string
	Created string
}

func logsSQLQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

// logsSeed replaces the whole _logs table with the provided rows using a
// single multi-values INSERT (same approach as tests.StubLogsData).
func logsSeed(t *testing.T, app *tests.TestApp, rows []logsSeedRow) {
	t.Helper()

	if _, err := app.AuxDB().NewQuery("DELETE FROM {{_logs}}").Execute(); err != nil {
		t.Fatalf("Failed to clear _logs: %v", err)
	}

	if len(rows) == 0 {
		return
	}

	var sql strings.Builder
	sql.WriteString("INSERT INTO {{_logs}} ([[id]],[[level]],[[message]],[[data]],[[created]],[[updated]]) VALUES ")
	for i, row := range rows {
		if i > 0 {
			sql.WriteString(",")
		}
		fmt.Fprintf(&sql,
			"(%s,%d,%s,%s,%s,%s)",
			logsSQLQuote(row.ID),
			row.Level,
			logsSQLQuote(row.Message),
			logsSQLQuote(row.Data),
			logsSQLQuote(row.Created),
			logsSQLQuote(row.Created),
		)
	}

	if _, err := app.AuxDB().NewQuery(sql.String()).Execute(); err != nil {
		t.Fatalf("Failed to seed _logs: %v", err)
	}
}

func logsCount(t *testing.T, app *tests.TestApp, expr dbx.Expression) int {
	t.Helper()

	var count int
	query := app.LogQuery().Select("COUNT([[id]])")
	if expr != nil {
		query.AndWhere(expr)
	}
	if err := query.Row(&count); err != nil {
		t.Fatalf("Failed to count logs: %v", err)
	}
	return count
}

func logsLikeExpr(column, prefix string) dbx.Expression {
	return dbx.NewExp("[["+column+"]] LIKE {:prefix}", dbx.Params{"prefix": prefix})
}

// -------------------------------------------------------------------
// Table-driven API contract tests (preview + selective delete)
// -------------------------------------------------------------------

func TestLogsPreviewEndpoint(t *testing.T) {
	t.Parallel()

	scenarios := []tests.ApiScenario{
		{
			Name:            "unauthorized",
			Method:          http.MethodGet,
			URL:             "/api/logs/preview",
			ExpectedStatus:  401,
			ExpectedContent: []string{`"data":{}`},
			ExpectedEvents:  map[string]int{"*": 0},
		},
		{
			Name:   "authorized as regular user",
			Method: http.MethodGet,
			URL:    "/api/logs/preview",
			Headers: map[string]string{
				"Authorization": logsCleanupRegularToken,
			},
			ExpectedStatus:  403,
			ExpectedContent: []string{`"data":{}`},
			ExpectedEvents:  map[string]int{"*": 0},
		},
		{
			Name:   "superuser preview all stub logs with default batch size",
			Method: http.MethodGet,
			URL:    "/api/logs/preview",
			Headers: map[string]string{
				"Authorization": logsCleanupSuperuserToken,
			},
			BeforeTestFunc: func(t testing.TB, app *tests.TestApp, e *core.ServeEvent) {
				if err := tests.StubLogsData(app); err != nil {
					t.Fatal(err)
				}
			},
			ExpectedStatus: 200,
			ExpectedContent: []string{
				`"count":2`,
				`"earliest":"2022-05-01 10:00:00.123Z"`,
				`"latest":"2022-05-02 10:00:00.123Z"`,
				`"batchSize":1000`,
			},
			ExpectedEvents: map[string]int{"*": 0},
		},
		{
			Name:   "superuser preview reuses list filter syntax",
			Method: http.MethodGet,
			URL:    "/api/logs/preview?filter=data.status%3E200",
			Headers: map[string]string{
				"Authorization": logsCleanupSuperuserToken,
			},
			BeforeTestFunc: func(t testing.TB, app *tests.TestApp, e *core.ServeEvent) {
				if err := tests.StubLogsData(app); err != nil {
					t.Fatal(err)
				}
			},
			ExpectedStatus: 200,
			ExpectedContent: []string{
				`"count":1`,
				`"earliest":"2022-05-02 10:00:00.123Z"`,
				`"latest":"2022-05-02 10:00:00.123Z"`,
				`"batchSize":1000`,
			},
			ExpectedEvents: map[string]int{"*": 0},
		},
		{
			Name:   "superuser preview honors explicit batch size",
			Method: http.MethodGet,
			URL:    "/api/logs/preview?filter=data.status%3E200&batchSize=5",
			Headers: map[string]string{
				"Authorization": logsCleanupSuperuserToken,
			},
			BeforeTestFunc: func(t testing.TB, app *tests.TestApp, e *core.ServeEvent) {
				if err := tests.StubLogsData(app); err != nil {
					t.Fatal(err)
				}
			},
			ExpectedStatus: 200,
			ExpectedContent: []string{
				`"count":1`,
				`"batchSize":5`,
			},
			ExpectedEvents: map[string]int{"*": 0},
		},
		{
			Name:   "clean/preview alias works with the same filter",
			Method: http.MethodGet,
			URL:    "/api/logs/clean/preview?filter=data.status%3E200",
			Headers: map[string]string{
				"Authorization": logsCleanupSuperuserToken,
			},
			BeforeTestFunc: func(t testing.TB, app *tests.TestApp, e *core.ServeEvent) {
				if err := tests.StubLogsData(app); err != nil {
					t.Fatal(err)
				}
			},
			ExpectedStatus:  200,
			ExpectedContent: []string{`"count":1`},
			ExpectedEvents:  map[string]int{"*": 0},
		},
		{
			Name:   "cleanup/preview alias works with the same filter",
			Method: http.MethodGet,
			URL:    "/api/logs/cleanup/preview?filter=data.status%3E200",
			Headers: map[string]string{
				"Authorization": logsCleanupSuperuserToken,
			},
			BeforeTestFunc: func(t testing.TB, app *tests.TestApp, e *core.ServeEvent) {
				if err := tests.StubLogsData(app); err != nil {
					t.Fatal(err)
				}
			},
			ExpectedStatus:  200,
			ExpectedContent: []string{`"count":1`},
			ExpectedEvents:  map[string]int{"*": 0},
		},
		{
			Name:   "POST /preview accepts the filter in a JSON body",
			Method: http.MethodPost,
			URL:    "/api/logs/preview",
			Headers: map[string]string{
				"Authorization": logsCleanupSuperuserToken,
			},
			Body: strings.NewReader(`{"filter":"data.status>200","batchSize":7}`),
			BeforeTestFunc: func(t testing.TB, app *tests.TestApp, e *core.ServeEvent) {
				if err := tests.StubLogsData(app); err != nil {
					t.Fatal(err)
				}
			},
			ExpectedStatus: 200,
			ExpectedContent: []string{
				`"count":1`,
				`"batchSize":7`,
			},
			ExpectedEvents: map[string]int{"*": 0},
		},
		{
			Name:   "invalid filter is rejected with 400",
			Method: http.MethodGet,
			URL:    "/api/logs/preview?filter=level%20%3E%3D%20",
			Headers: map[string]string{
				"Authorization": logsCleanupSuperuserToken,
			},
			BeforeTestFunc: func(t testing.TB, app *tests.TestApp, e *core.ServeEvent) {
				if err := tests.StubLogsData(app); err != nil {
					t.Fatal(err)
				}
			},
			ExpectedStatus:  400,
			ExpectedContent: []string{`"status":400`, `"message":"Invalid filter format."`},
			ExpectedEvents:  map[string]int{"*": 0},
		},
	}

	for _, scenario := range scenarios {
		scenario.Test(t)
	}
}

func TestLogsSelectiveCleanupEndpoint(t *testing.T) {
	t.Parallel()

	stubRemainingIDs := func(wantID string, wantCount int) func(t testing.TB, app *tests.TestApp, res *http.Response) {
		return func(t testing.TB, app *tests.TestApp, res *http.Response) {
			var found []core.Log
			if err := app.LogQuery().All(&found); err != nil {
				t.Fatal(err)
			}
			if len(found) != wantCount {
				ids := make([]string, 0, len(found))
				for _, log := range found {
					ids = append(ids, log.Id)
				}
				t.Fatalf("Expected %d logs remaining, got %d (%v)", wantCount, len(found), ids)
			}
			if wantCount == 1 && found[0].Id != wantID {
				t.Fatalf("Expected remaining log id %q, got %q", wantID, found[0].Id)
			}
		}
	}

	scenarios := []tests.ApiScenario{
		{
			Name:            "DELETE with filter unauthorized",
			Method:          http.MethodDelete,
			URL:             "/api/logs?filter=level%3D8",
			ExpectedStatus:  401,
			ExpectedContent: []string{`"data":{}`},
			ExpectedEvents:  map[string]int{"*": 0},
		},
		{
			Name:   "DELETE with filter as regular user",
			Method: http.MethodDelete,
			URL:    "/api/logs?filter=level%3D8",
			Headers: map[string]string{
				"Authorization": logsCleanupRegularToken,
			},
			ExpectedStatus:  403,
			ExpectedContent: []string{`"data":{}`},
			ExpectedEvents:  map[string]int{"*": 0},
		},
		{
			Name:   "DELETE with filter deletes only matching rows and returns summary",
			Method: http.MethodDelete,
			URL:    "/api/logs?filter=data.status%3E200",
			Headers: map[string]string{
				"Authorization": logsCleanupSuperuserToken,
			},
			BeforeTestFunc: func(t testing.TB, app *tests.TestApp, e *core.ServeEvent) {
				if err := tests.StubLogsData(app); err != nil {
					t.Fatal(err)
				}
			},
			AfterTestFunc:  stubRemainingIDs("873f2133-9f38-44fb-bf82-c8f53b310d91", 1),
			ExpectedStatus: 200,
			ExpectedContent: []string{
				`"deleted":1`,
				`"batches":1`,
				`"batchSize":1000`,
			},
			ExpectedEvents: map[string]int{"*": 0},
		},
		{
			Name:   "DELETE with invalid filter performs no deletion",
			Method: http.MethodDelete,
			URL:    "/api/logs?filter=not%20a%20valid%20filter%21%21%21",
			Headers: map[string]string{
				"Authorization": logsCleanupSuperuserToken,
			},
			BeforeTestFunc: func(t testing.TB, app *tests.TestApp, e *core.ServeEvent) {
				if err := tests.StubLogsData(app); err != nil {
					t.Fatal(err)
				}
			},
			AfterTestFunc:   stubRemainingIDs("", 2),
			ExpectedStatus:  400,
			ExpectedContent: []string{`"status":400`, `"message":"Invalid filter format."`},
			ExpectedEvents:  map[string]int{"*": 0},
		},
		{
			Name:   "DELETE with oversized batch size is clamped",
			Method: http.MethodDelete,
			URL:    "/api/logs?filter=level%3E%3D0&batchSize=999999",
			Headers: map[string]string{
				"Authorization": logsCleanupSuperuserToken,
			},
			BeforeTestFunc: func(t testing.TB, app *tests.TestApp, e *core.ServeEvent) {
				if err := tests.StubLogsData(app); err != nil {
					t.Fatal(err)
				}
			},
			AfterTestFunc:  stubRemainingIDs("", 0),
			ExpectedStatus: 200,
			ExpectedContent: []string{
				`"deleted":2`,
				`"batches":1`,
				`"batchSize":10000`,
			},
			ExpectedEvents: map[string]int{"*": 0},
		},
		{
			Name:   "POST /clean with JSON body executes the confirmed cleanup",
			Method: http.MethodPost,
			URL:    "/api/logs/clean",
			Headers: map[string]string{
				"Authorization": logsCleanupSuperuserToken,
			},
			Body: strings.NewReader(`{"filter":"level = 0","batchSize":10}`),
			BeforeTestFunc: func(t testing.TB, app *tests.TestApp, e *core.ServeEvent) {
				if err := tests.StubLogsData(app); err != nil {
					t.Fatal(err)
				}
			},
			AfterTestFunc:  stubRemainingIDs("f2133873-44fb-9f38-bf82-c918f53b310d", 1),
			ExpectedStatus: 200,
			ExpectedContent: []string{
				`"deleted":1`,
				`"batches":1`,
				`"batchSize":10`,
			},
			ExpectedEvents: map[string]int{"*": 0},
		},
		{
			Name:   "POST /clean without filter is rejected",
			Method: http.MethodPost,
			URL:    "/api/logs/clean",
			Headers: map[string]string{
				"Authorization": logsCleanupSuperuserToken,
			},
			Body: strings.NewReader(`{"batchSize":10}`),
			BeforeTestFunc: func(t testing.TB, app *tests.TestApp, e *core.ServeEvent) {
				if err := tests.StubLogsData(app); err != nil {
					t.Fatal(err)
				}
			},
			AfterTestFunc:   stubRemainingIDs("", 2),
			ExpectedStatus:  400,
			ExpectedContent: []string{`"status":400`},
			ExpectedEvents:  map[string]int{"*": 0},
		},
		{
			Name:   "POST /clean with invalid body filter performs no deletion",
			Method: http.MethodPost,
			URL:    "/api/logs/clean",
			Headers: map[string]string{
				"Authorization": logsCleanupSuperuserToken,
			},
			Body: strings.NewReader(`{"filter":"level >="}`),
			BeforeTestFunc: func(t testing.TB, app *tests.TestApp, e *core.ServeEvent) {
				if err := tests.StubLogsData(app); err != nil {
					t.Fatal(err)
				}
			},
			AfterTestFunc:   stubRemainingIDs("", 2),
			ExpectedStatus:  400,
			ExpectedContent: []string{`"Invalid filter format."`},
			ExpectedEvents:  map[string]int{"*": 0},
		},
		{
			Name:   "POST /cleanup alias with query filter deletes matching rows",
			Method: http.MethodPost,
			URL:    "/api/logs/cleanup?filter=level%3D8",
			Headers: map[string]string{
				"Authorization": logsCleanupSuperuserToken,
			},
			BeforeTestFunc: func(t testing.TB, app *tests.TestApp, e *core.ServeEvent) {
				if err := tests.StubLogsData(app); err != nil {
					t.Fatal(err)
				}
			},
			AfterTestFunc:   stubRemainingIDs("873f2133-9f38-44fb-bf82-c8f53b310d91", 1),
			ExpectedStatus:  200,
			ExpectedContent: []string{`"deleted":1`},
			ExpectedEvents:  map[string]int{"*": 0},
		},
		{
			Name:   "POST /clean dryRun returns preview and deletes nothing",
			Method: http.MethodPost,
			URL:    "/api/logs/clean",
			Headers: map[string]string{
				"Authorization": logsCleanupSuperuserToken,
			},
			Body: strings.NewReader(`{"filter":"level = 8","dryRun":true}`),
			BeforeTestFunc: func(t testing.TB, app *tests.TestApp, e *core.ServeEvent) {
				if err := tests.StubLogsData(app); err != nil {
					t.Fatal(err)
				}
			},
			AfterTestFunc:  stubRemainingIDs("", 2),
			ExpectedStatus: 200,
			ExpectedContent: []string{
				`"count":1`,
				`"earliest":"2022-05-02 10:00:00.123Z"`,
			},
			ExpectedEvents: map[string]int{"*": 0},
		},
	}

	for _, scenario := range scenarios {
		scenario.Test(t)
	}
}

// -------------------------------------------------------------------
// Full acceptance: mixed levels + concurrent writes + preview/cleanup
// + legacy DELETE compatibility.
// -------------------------------------------------------------------

func TestLogsCleanupAcceptanceMixedLevelsConcurrentWritesAndLegacyTruncate(t *testing.T) {
	app, mux := logsCleanupMux(t)

	const (
		targetN          = 2000 // sensitive May-2022 logs matching the cleanup filter
		lowLevelN        = 100  // in-window but level 0/1 (excluded by level >= 4)
		outWindowN       = 100  // level >= 4 + sensitive but in Jan-2023 (outside window)
		ordinaryN        = 100  // in-window level 8 but data.sensitive != 1
		batchSize        = 33   // small enough to force many batches
		writerGoroutines = 16
	)

	windowFilter := `level >= 4 && created >= "2022-05-01 00:00:00.000Z" && created < "2022-06-01 00:00:00.000Z" && data.sensitive = 1`

	layout := "2006-01-02 15:04:05.000Z"
	formatDate := func(year int, month time.Month, day, hour, minute, second int) string {
		return time.Date(year, month, day, hour, minute, second, 0, time.UTC).Format(layout)
	}

	rows := make([]logsSeedRow, 0, targetN+lowLevelN+outWindowN+ordinaryN)

	// Target group: mixed WARN(4)/ERROR(8) levels inside the May 2022
	// window with sensitive marker in data. These must be previewed and
	// deleted exactly.
	var expectedEarliest, expectedLatest time.Time
	for i := 0; i < targetN; i++ {
		day := 1 + i%28
		hour := i % 24
		minute := (i * 7) % 60
		second := (i * 13) % 60
		created := time.Date(2022, time.May, day, hour, minute, second, 0, time.UTC)
		if i == 0 || created.Before(expectedEarliest) {
			expectedEarliest = created
		}
		if i == 0 || created.After(expectedLatest) {
			expectedLatest = created
		}
		level := 4
		if i%2 == 1 {
			level = 8
		}
		rows = append(rows, logsSeedRow{
			ID:      fmt.Sprintf("lctgt%08d", i),
			Level:   level,
			Message: fmt.Sprintf("sensitive-window-2022-05-%02d-%d", day, i),
			Data:    fmt.Sprintf(`{"sensitive":1,"idx":%d}`, i),
			Created: created.Format(layout),
		})
	}

	// In-window but low severity levels: must be preserved.
	for i := 0; i < lowLevelN; i++ {
		level := 0
		if i%2 == 0 {
			level = 1
		}
		rows = append(rows, logsSeedRow{
			ID:      fmt.Sprintf("lclow%08d", i),
			Level:   level,
			Message: "lowlevel-group-marker",
			Data:    fmt.Sprintf(`{"sensitive":1,"idx":%d}`, targetN+i),
			Created: formatDate(2022, time.May, 10+i%18, i%24, (i*3)%60, (i*11)%60),
		})
	}

	// High severity + sensitive but outside the time window: must be preserved.
	for i := 0; i < outWindowN; i++ {
		rows = append(rows, logsSeedRow{
			ID:      fmt.Sprintf("lcwin%08d", i),
			Level:   8,
			Message: "window-2023-group-marker",
			Data:    fmt.Sprintf(`{"sensitive":1,"idx":%d}`, targetN+lowLevelN+i),
			Created: formatDate(2023, time.January, 1+i%28, i%24, (i*5)%60, (i*17)%60),
		})
	}

	// In-window high severity but not marked sensitive: must be preserved.
	for i := 0; i < ordinaryN; i++ {
		rows = append(rows, logsSeedRow{
			ID:      fmt.Sprintf("lcord%08d", i),
			Level:   8,
			Message: "ordinary-group-marker",
			Data:    fmt.Sprintf(`{"status":200,"idx":%d}`, i),
			Created: formatDate(2022, time.May, 5+i%24, i%24, (i*9)%60, (i*7)%60),
		})
	}

	logsSeed(t, app, rows)

	if total := logsCount(t, app, nil); total != len(rows) {
		t.Fatalf("Seeded %d rows but table has %d", len(rows), total)
	}

	filterQuery := url.Values{"filter": {windowFilter}, "batchSize": {fmt.Sprintf("%d", batchSize)}}.Encode()

	// 1) Preview the exact target set before any deletion or writer storm.
	rec := logsCleanupDo(t, mux, http.MethodGet, "/api/logs/preview?"+filterQuery, logsCleanupSuperuserToken, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("Preview status = %d, body: %s", rec.Code, rec.Body.String())
	}
	preview := logsCleanupDecode[logsCleanupPreviewBody](t, rec)
	if preview.Count != targetN {
		t.Fatalf("Preview count = %d, want %d", preview.Count, targetN)
	}
	if preview.BatchSize != batchSize {
		t.Fatalf("Preview batchSize = %d, want %d", preview.BatchSize, batchSize)
	}
	if preview.Earliest == nil || *preview.Earliest != expectedEarliest.Format(layout) {
		t.Fatalf("Preview earliest = %v, want %s", preview.Earliest, expectedEarliest.Format(layout))
	}
	if preview.Latest == nil || *preview.Latest != expectedLatest.Format(layout) {
		t.Fatalf("Preview latest = %v, want %s", preview.Latest, expectedLatest.Format(layout))
	}

	// The preview alias must agree with the canonical endpoint.
	recAlias := logsCleanupDo(t, mux, http.MethodGet, "/api/logs/clean/preview?"+filterQuery, logsCleanupSuperuserToken, nil)
	if recAlias.Code != http.StatusOK {
		t.Fatalf("Alias preview status = %d, body: %s", recAlias.Code, recAlias.Body.String())
	}
	aliasPreview := logsCleanupDecode[logsCleanupPreviewBody](t, recAlias)
	if aliasPreview.Count != targetN || aliasPreview.Earliest == nil || aliasPreview.Latest == nil {
		t.Fatalf("Alias preview mismatch: %+v", aliasPreview)
	}

	// Preview with no filter reports the whole seeded table.
	recAll := logsCleanupDo(t, mux, http.MethodGet, "/api/logs/preview", logsCleanupSuperuserToken, nil)
	if recAll.Code != http.StatusOK {
		t.Fatalf("Preview-all status = %d, body: %s", recAll.Code, recAll.Body.String())
	}
	previewAll := logsCleanupDecode[logsCleanupPreviewBody](t, recAll)
	if previewAll.Count != len(rows) || previewAll.Earliest == nil || previewAll.Latest == nil {
		t.Fatalf("Preview-all mismatch: %+v (want count %d)", previewAll, len(rows))
	}

	// Invalid filter must be rejected by the preview endpoint.
	recBad := logsCleanupDo(t, mux, http.MethodGet, "/api/logs/preview?filter="+url.QueryEscape("level >="), logsCleanupSuperuserToken, nil)
	if recBad.Code != http.StatusBadRequest {
		t.Fatalf("Invalid preview filter status = %d, want 400, body: %s", recBad.Code, recBad.Body.String())
	}
	if total := logsCount(t, app, nil); total != len(rows) {
		t.Fatalf("Invalid preview changed data: total = %d, want %d", total, len(rows))
	}

	// 2) Concurrent writer storm: new logs with current timestamps that do
	// not match the May-2022 window filter. They run for the whole
	// duration of the confirmed cleanup.
	var writerWG sync.WaitGroup
	var writerInserted atomic.Int64
	stopWriters := make(chan struct{})
	var stopWritersOnce sync.Once
	stopWritersAndWait := func() {
		stopWritersOnce.Do(func() { close(stopWriters) })
		writerWG.Wait()
	}
	// Ensure the storm is always stopped before the test app is torn down
	// (app.Cleanup is registered via t.Cleanup and runs after this defer).
	defer stopWritersAndWait()

	writerLevels := []int{0, 4, 8}
	for g := 0; g < writerGoroutines; g++ {
		writerWG.Add(1)
		go func(g int) {
			defer writerWG.Done()
			for i := 0; ; i++ {
				select {
				case <-stopWriters:
					return
				default:
				}

				id := fmt.Sprintf("lcwr%02d-%08d", g, i)
				created := time.Now().UTC().Format(layout)
				level := writerLevels[(g+i)%len(writerLevels)]
				message := fmt.Sprintf("concurrent-writer-%02d-%08d", g, i)
				data := fmt.Sprintf(`{"writer":1,"g":%d,"i":%d}`, g, i)
				row := logsSeedRow{ID: id, Level: level, Message: message, Data: data, Created: created}
				if err := logsInsertOne(app, row); err == nil {
					writerInserted.Add(1)
				}
			}
		}(g)
	}

	// 3) Confirm the selective cleanup through the legacy-compatible
	// DELETE /api/logs endpoint carrying the same filter and batch size.
	recClean := logsCleanupDo(t, mux, http.MethodDelete, "/api/logs?"+filterQuery, logsCleanupSuperuserToken, nil)
	if recClean.Code != http.StatusOK {
		t.Fatalf("Filtered DELETE status = %d, want 200, body: %s", recClean.Code, recClean.Body.String())
	}
	cleanResult := logsCleanupDecode[logsCleanupResultBody](t, recClean)
	wantBatches := (targetN + batchSize - 1) / batchSize
	if cleanResult.Deleted != targetN {
		t.Fatalf("Cleanup deleted = %d, want %d", cleanResult.Deleted, targetN)
	}
	if cleanResult.Batches != wantBatches {
		t.Fatalf("Cleanup batches = %d, want %d (batchSize %d)", cleanResult.Batches, wantBatches, batchSize)
	}
	if cleanResult.BatchSize != batchSize {
		t.Fatalf("Cleanup batchSize = %d, want %d", cleanResult.BatchSize, batchSize)
	}

	// Stop the writer storm and wait for all in-flight inserts.
	stopWritersAndWait()
	insertedWriters := int(writerInserted.Load())
	t.Logf("concurrent writer storm inserted %d logs while cleanup was running", insertedWriters)
	if insertedWriters == 0 {
		t.Fatal("Concurrent writer storm did not insert any rows")
	}

	// 4) Verify the selective result and preservation of everything else.
	if got := logsCount(t, app, logsLikeExpr("id", "lctgt%")); got != 0 {
		t.Fatalf("Target rows remaining = %d, want 0", got)
	}
	if got := logsCount(t, app, logsLikeExpr("id", "lclow%")); got != lowLevelN {
		t.Fatalf("Low-level rows remaining = %d, want %d", got, lowLevelN)
	}
	if got := logsCount(t, app, logsLikeExpr("id", "lcwin%")); got != outWindowN {
		t.Fatalf("Out-of-window rows remaining = %d, want %d", got, outWindowN)
	}
	if got := logsCount(t, app, logsLikeExpr("id", "lcord%")); got != ordinaryN {
		t.Fatalf("Ordinary non-sensitive rows remaining = %d, want %d", got, ordinaryN)
	}
	if got := logsCount(t, app, logsLikeExpr("message", "concurrent-writer-%")); got != insertedWriters {
		t.Fatalf("Concurrent writer rows remaining = %d, want %d (inserted)", got, insertedWriters)
	}
	wantTotal := lowLevelN + outWindowN + ordinaryN + insertedWriters
	if got := logsCount(t, app, nil); got != wantTotal {
		t.Fatalf("Total logs after selective cleanup = %d, want %d", got, wantTotal)
	}

	// The same filter now previews zero matches with null time bounds.
	recEmpty := logsCleanupDo(t, mux, http.MethodGet, "/api/logs/preview?"+filterQuery, logsCleanupSuperuserToken, nil)
	if recEmpty.Code != http.StatusOK {
		t.Fatalf("Post-cleanup preview status = %d, body: %s", recEmpty.Code, recEmpty.Body.String())
	}
	emptyPreview := logsCleanupDecode[logsCleanupPreviewBody](t, recEmpty)
	if emptyPreview.Count != 0 || emptyPreview.Earliest != nil || emptyPreview.Latest != nil {
		t.Fatalf("Post-cleanup preview mismatch: %+v", emptyPreview)
	}

	// An invalid filter on the DELETE path must not delete anything either.
	beforeInvalid := logsCount(t, app, nil)
	recBadDelete := logsCleanupDo(t, mux, http.MethodDelete, "/api/logs?filter="+url.QueryEscape("level >="), logsCleanupSuperuserToken, nil)
	if recBadDelete.Code != http.StatusBadRequest {
		t.Fatalf("Invalid DELETE filter status = %d, want 400, body: %s", recBadDelete.Code, recBadDelete.Body.String())
	}
	if after := logsCount(t, app, nil); after != beforeInvalid {
		t.Fatalf("Invalid DELETE deleted rows: total before=%d after=%d", beforeInvalid, after)
	}

	// 5) The explicit POST /clean confirmation endpoint removes the
	// low-level group via a body filter.
	recPostClean := logsCleanupDo(t, mux, http.MethodPost, "/api/logs/clean", logsCleanupSuperuserToken,
		map[string]any{"filter": "message = 'lowlevel-group-marker'", "batchSize": 50})
	if recPostClean.Code != http.StatusOK {
		t.Fatalf("POST /clean status = %d, body: %s", recPostClean.Code, recPostClean.Body.String())
	}
	postResult := logsCleanupDecode[logsCleanupResultBody](t, recPostClean)
	if postResult.Deleted != lowLevelN {
		t.Fatalf("POST /clean deleted = %d, want %d", postResult.Deleted, lowLevelN)
	}
	if got := logsCount(t, app, logsLikeExpr("id", "lclow%")); got != 0 {
		t.Fatalf("Low-level rows after POST /clean = %d, want 0", got)
	}

	// The /cleanup alias with a query filter removes the ordinary group.
	ordinaryTarget := url.Values{"filter": {`message = 'ordinary-group-marker'`}}.Encode()
	recAliasClean := logsCleanupDo(t, mux, http.MethodPost, "/api/logs/cleanup?"+ordinaryTarget, logsCleanupSuperuserToken, nil)
	if recAliasClean.Code != http.StatusOK {
		t.Fatalf("POST /cleanup alias status = %d, body: %s", recAliasClean.Code, recAliasClean.Body.String())
	}
	aliasResult := logsCleanupDecode[logsCleanupResultBody](t, recAliasClean)
	if aliasResult.Deleted != ordinaryN {
		t.Fatalf("POST /cleanup deleted = %d, want %d", aliasResult.Deleted, ordinaryN)
	}
	if got := logsCount(t, app, logsLikeExpr("id", "lcord%")); got != 0 {
		t.Fatalf("Ordinary rows after alias cleanup = %d, want 0", got)
	}

	// dryRun must not delete the out-of-window group.
	recDry := logsCleanupDo(t, mux, http.MethodPost, "/api/logs/clean", logsCleanupSuperuserToken,
		map[string]any{"filter": "message = 'window-2023-group-marker'", "dryRun": true})
	if recDry.Code != http.StatusOK {
		t.Fatalf("dryRun status = %d, body: %s", recDry.Code, recDry.Body.String())
	}
	dryPreview := logsCleanupDecode[logsCleanupPreviewBody](t, recDry)
	if dryPreview.Count != outWindowN {
		t.Fatalf("dryRun preview count = %d, want %d", dryPreview.Count, outWindowN)
	}
	if got := logsCount(t, app, logsLikeExpr("id", "lcwin%")); got != outWindowN {
		t.Fatalf("Out-of-window rows after dryRun = %d, want %d", got, outWindowN)
	}

	// 6) Old interface compatibility: bare DELETE /api/logs (no filter)
	// still performs the legacy full truncate with 204 and an empty body.
	recLegacy := logsCleanupDo(t, mux, http.MethodDelete, "/api/logs", logsCleanupSuperuserToken, nil)
	if recLegacy.Code != http.StatusNoContent {
		t.Fatalf("Legacy DELETE status = %d, want 204, body: %s", recLegacy.Code, recLegacy.Body.String())
	}
	if recLegacy.Body.Len() != 0 {
		t.Fatalf("Legacy DELETE body must be empty, got %q", recLegacy.Body.String())
	}
	if got := logsCount(t, app, nil); got != 0 {
		t.Fatalf("Legacy truncate left %d logs, want 0", got)
	}

	// The new preview on an empty table reports zero and null bounds.
	recEmptyAll := logsCleanupDo(t, mux, http.MethodGet, "/api/logs/preview", logsCleanupSuperuserToken, nil)
	if recEmptyAll.Code != http.StatusOK {
		t.Fatalf("Empty preview status = %d, body: %s", recEmptyAll.Code, recEmptyAll.Body.String())
	}
	emptyAll := logsCleanupDecode[logsCleanupPreviewBody](t, recEmptyAll)
	if emptyAll.Count != 0 || emptyAll.Earliest != nil || emptyAll.Latest != nil {
		t.Fatalf("Empty-table preview mismatch: %+v", emptyAll)
	}
}

// logsInsertOne inserts a single log row (used by the concurrent writer
// storm). It returns the error so the storm can count successful writes
// instead of failing the test from a background goroutine.
func logsInsertOne(app *tests.TestApp, row logsSeedRow) error {
	query := fmt.Sprintf(
		"INSERT INTO {{_logs}} ([[id]],[[level]],[[message]],[[data]],[[created]],[[updated]]) VALUES (%s,%d,%s,%s,%s,%s)",
		logsSQLQuote(row.ID),
		row.Level,
		logsSQLQuote(row.Message),
		logsSQLQuote(row.Data),
		logsSQLQuote(row.Created),
		logsSQLQuote(row.Created),
	)
	_, err := app.AuxDB().NewQuery(query).Execute()
	return err
}
