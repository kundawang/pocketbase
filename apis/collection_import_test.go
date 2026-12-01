package apis_test

import (
	"encoding/json/v2"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tests"
)

func TestCollectionsImport(t *testing.T) {
	t.Parallel()

	totalCollections := 16

	scenarios := []tests.ApiScenario{
		{
			Name:            "unauthorized",
			Method:          http.MethodPut,
			URL:             "/api/collections/import",
			ExpectedStatus:  401,
			ExpectedContent: []string{`"data":{}`},
			ExpectedEvents:  map[string]int{"*": 0},
		},
		{
			Name:   "authorized as regular user",
			Method: http.MethodPut,
			URL:    "/api/collections/import",
			Headers: map[string]string{
				"Authorization": "eyJhbGciOiJIUzI1NiJ9.eyJpZCI6IjRxMXhsY2xtZmxva3UzMyIsInR5cGUiOiJhdXRoIiwiY29sbGVjdGlvbklkIjoiX3BiX3VzZXJzX2F1dGhfIiwiZXhwIjoyNTI0NjA0NDYxLCJyZWZyZXNoYWJsZSI6dHJ1ZX0.ZT3F0Z3iM-xbGgSG3LEKiEzHrPHr8t8IuHLZGGNuxLo",
			},
			ExpectedStatus:  403,
			ExpectedContent: []string{`"data":{}`},
			ExpectedEvents:  map[string]int{"*": 0},
		},
		{
			Name:   "authorized as superuser + empty collections",
			Method: http.MethodPut,
			URL:    "/api/collections/import",
			Body:   strings.NewReader(`{"collections":[]}`),
			Headers: map[string]string{
				"Authorization": "eyJhbGciOiJIUzI1NiJ9.eyJpZCI6InN5d2JoZWNuaDQ2cmhtMCIsInR5cGUiOiJhdXRoIiwiY29sbGVjdGlvbklkIjoicGJjXzMxNDI2MzU4MjMiLCJleHAiOjI1MjQ2MDQ0NjEsInJlZnJlc2hhYmxlIjp0cnVlfQ.UXgO3j-0BumcugrFjbd7j0M4MQvbrLggLlcu_YNGjoY",
			},
			ExpectedStatus: 400,
			ExpectedContent: []string{
				`"data":{`,
				`"collections":{"code":"validation_required"`,
			},
			ExpectedEvents: map[string]int{"*": 0},
			AfterTestFunc: func(t testing.TB, app *tests.TestApp, res *http.Response) {
				collections := []*core.Collection{}
				if err := app.CollectionQuery().All(&collections); err != nil {
					t.Fatal(err)
				}
				expected := totalCollections
				if len(collections) != expected {
					t.Fatalf("Expected %d collections, got %d", expected, len(collections))
				}
			},
		},
		{
			Name:   "authorized as superuser + collections validator failure",
			Method: http.MethodPut,
			URL:    "/api/collections/import",
			Body: strings.NewReader(`{
				"collections":[
					{"name": "import1"},
					{
						"name": "import2",
						"fields": [
							{
							  "id": "koih1lqx",
							  "name": "expand",
							  "type": "text"
							}
						]
					}
				]
			}`),
			Headers: map[string]string{
				"Authorization": "eyJhbGciOiJIUzI1NiJ9.eyJpZCI6InN5d2JoZWNuaDQ2cmhtMCIsInR5cGUiOiJhdXRoIiwiY29sbGVjdGlvbklkIjoicGJjXzMxNDI2MzU4MjMiLCJleHAiOjI1MjQ2MDQ0NjEsInJlZnJlc2hhYmxlIjp0cnVlfQ.UXgO3j-0BumcugrFjbd7j0M4MQvbrLggLlcu_YNGjoY",
			},
			ExpectedStatus: 400,
			ExpectedContent: []string{
				`"data":{`,
				`"collections":{"code":"validation_collections_import_failure"`,
				`import2`,
				`fields`,
			},
			NotExpectedContent: []string{"Raw error:"},
			ExpectedEvents: map[string]int{
				"*":                            0,
				"OnCollectionsImportRequest":   1,
				"OnCollectionCreate":           2,
				"OnCollectionCreateExecute":    2,
				"OnCollectionAfterCreateError": 2,
				"OnModelCreate":                2,
				"OnModelCreateExecute":         2,
				"OnModelAfterCreateError":      2,
			},
			AfterTestFunc: func(t testing.TB, app *tests.TestApp, res *http.Response) {
				collections := []*core.Collection{}
				if err := app.CollectionQuery().All(&collections); err != nil {
					t.Fatal(err)
				}
				expected := totalCollections
				if len(collections) != expected {
					t.Fatalf("Expected %d collections, got %d", expected, len(collections))
				}
			},
		},
		{
			Name:   "authorized as superuser + non-validator failure",
			Method: http.MethodPut,
			URL:    "/api/collections/import",
			Body: strings.NewReader(`{
				"collections":[
					{
						"name": "import1",
						"fields": [
							{
							  "id": "koih1lqx",
							  "name": "test",
							  "type": "text"
							}
						]
					},
					{
						"name": "import2",
						"fields": [
							{
							  "id": "koih1lqx",
							  "name": "test",
							  "type": "text"
							}
						],
						"indexes": [
							"create index idx_test on import2 (test)"
						]
					}
				]
			}`),
			Headers: map[string]string{
				"Authorization": "eyJhbGciOiJIUzI1NiJ9.eyJpZCI6InN5d2JoZWNuaDQ2cmhtMCIsInR5cGUiOiJhdXRoIiwiY29sbGVjdGlvbklkIjoicGJjXzMxNDI2MzU4MjMiLCJleHAiOjI1MjQ2MDQ0NjEsInJlZnJlc2hhYmxlIjp0cnVlfQ.UXgO3j-0BumcugrFjbd7j0M4MQvbrLggLlcu_YNGjoY",
			},
			ExpectedStatus: 400,
			ExpectedContent: []string{
				`"data":{`,
				`"collections":{"code":"validation_collections_import_failure"`,
				`Raw error:`,
				`custom_error`,
			},
			ExpectedEvents: map[string]int{
				"*":                            0,
				"OnCollectionsImportRequest":   1,
				"OnCollectionCreate":           1,
				"OnCollectionAfterCreateError": 1,
				"OnModelCreate":                1,
				"OnModelAfterCreateError":      1,
			},
			BeforeTestFunc: func(t testing.TB, app *tests.TestApp, e *core.ServeEvent) {
				app.OnCollectionCreate().BindFunc(func(e *core.CollectionEvent) error {
					return errors.New("custom_error")
				})
			},
			AfterTestFunc: func(t testing.TB, app *tests.TestApp, res *http.Response) {
				collections := []*core.Collection{}
				if err := app.CollectionQuery().All(&collections); err != nil {
					t.Fatal(err)
				}
				expected := totalCollections
				if len(collections) != expected {
					t.Fatalf("Expected %d collections, got %d", expected, len(collections))
				}
			},
		},
		{
			Name:   "authorized as superuser + successful collections create",
			Method: http.MethodPut,
			URL:    "/api/collections/import",
			Body: strings.NewReader(`{
				"collections":[
					{
						"name": "import1",
						"fields": [
							{
							  "id": "koih1lqx",
							  "name": "test",
							  "type": "text"
							}
						]
					},
					{
						"name": "import2",
						"fields": [
							{
							  "id": "koih1lqx",
							  "name": "test",
							  "type": "text"
							}
						],
						"indexes": [
							"create index idx_test on import2 (test)"
						]
					},
					{
						"name": "auth_without_fields",
						"type": "auth"
					}
				]
			}`),
			Headers: map[string]string{
				"Authorization": "eyJhbGciOiJIUzI1NiJ9.eyJpZCI6InN5d2JoZWNuaDQ2cmhtMCIsInR5cGUiOiJhdXRoIiwiY29sbGVjdGlvbklkIjoicGJjXzMxNDI2MzU4MjMiLCJleHAiOjI1MjQ2MDQ0NjEsInJlZnJlc2hhYmxlIjp0cnVlfQ.UXgO3j-0BumcugrFjbd7j0M4MQvbrLggLlcu_YNGjoY",
			},
			ExpectedStatus: 204,
			ExpectedEvents: map[string]int{
				"*":                              0,
				"OnCollectionsImportRequest":     1,
				"OnCollectionCreate":             3,
				"OnCollectionCreateExecute":      3,
				"OnCollectionAfterCreateSuccess": 3,
				"OnModelCreate":                  3,
				"OnModelCreateExecute":           3,
				"OnModelAfterCreateSuccess":      3,
			},
			AfterTestFunc: func(t testing.TB, app *tests.TestApp, res *http.Response) {
				collections := []*core.Collection{}
				if err := app.CollectionQuery().All(&collections); err != nil {
					t.Fatal(err)
				}

				expected := totalCollections + 3
				if len(collections) != expected {
					t.Fatalf("Expected %d collections, got %d", expected, len(collections))
				}

				indexes, err := app.TableIndexes("import2")
				if err != nil || indexes["idx_test"] == "" {
					t.Fatalf("Missing index %s (%v)", "idx_test", err)
				}
			},
		},
		{
			Name:   "authorized as superuser + create/update/delete",
			Method: http.MethodPut,
			URL:    "/api/collections/import",
			Body: strings.NewReader(`{
				"deleteMissing": true,
				"collections":[
					{"name": "test123"},
					{
						"id":"wsmn24bux7wo113",
						"name":"demo1",
						"fields":[
							{
								"id":"_2hlxbmp",
								"name":"title",
								"type":"text",
								"required":true
							}
						],
						"indexes": []
					}
				]
			}`),
			Headers: map[string]string{
				"Authorization": "eyJhbGciOiJIUzI1NiJ9.eyJpZCI6InN5d2JoZWNuaDQ2cmhtMCIsInR5cGUiOiJhdXRoIiwiY29sbGVjdGlvbklkIjoicGJjXzMxNDI2MzU4MjMiLCJleHAiOjI1MjQ2MDQ0NjEsInJlZnJlc2hhYmxlIjp0cnVlfQ.UXgO3j-0BumcugrFjbd7j0M4MQvbrLggLlcu_YNGjoY",
			},
			ExpectedStatus: 204,
			ExpectedEvents: map[string]int{
				"*":                          0,
				"OnCollectionsImportRequest": 1,
				// ---
				"OnModelCreate":                  1,
				"OnModelCreateExecute":           1,
				"OnModelAfterCreateSuccess":      1,
				"OnCollectionCreate":             1,
				"OnCollectionCreateExecute":      1,
				"OnCollectionAfterCreateSuccess": 1,
				// ---
				"OnModelUpdate":                  1,
				"OnModelUpdateExecute":           1,
				"OnModelAfterUpdateSuccess":      1,
				"OnCollectionUpdate":             1,
				"OnCollectionUpdateExecute":      1,
				"OnCollectionAfterUpdateSuccess": 1,
				// ---
				"OnModelDelete":                  14,
				"OnModelAfterDeleteSuccess":      14,
				"OnModelDeleteExecute":           14,
				"OnCollectionDelete":             9,
				"OnCollectionDeleteExecute":      9,
				"OnCollectionAfterDeleteSuccess": 9,
				"OnRecordAfterDeleteSuccess":     5,
				"OnRecordDelete":                 5,
				"OnRecordDeleteExecute":          5,
			},
			AfterTestFunc: func(t testing.TB, app *tests.TestApp, res *http.Response) {
				collections := []*core.Collection{}
				if err := app.CollectionQuery().All(&collections); err != nil {
					t.Fatal(err)
				}

				systemCollections := 0
				for _, c := range collections {
					if c.System {
						systemCollections++
					}
				}

				expected := systemCollections + 2
				if len(collections) != expected {
					t.Fatalf("Expected %d collections, got %d", expected, len(collections))
				}
			},
		},
		{
			Name:   "OnCollectionsImportRequest tx body write check",
			Method: http.MethodPut,
			URL:    "/api/collections/import",
			Body: strings.NewReader(`{
				"deleteMissing": true,
				"collections":[
					{"name": "test123"},
					{
						"id":"wsmn24bux7wo113",
						"name":"demo1",
						"fields":[
							{
								"id":"_2hlxbmp",
								"name":"title",
								"type":"text",
								"required":true
							}
						],
						"indexes": []
					}
				]
			}`),
			Headers: map[string]string{
				"Authorization": "eyJhbGciOiJIUzI1NiJ9.eyJpZCI6InN5d2JoZWNuaDQ2cmhtMCIsInR5cGUiOiJhdXRoIiwiY29sbGVjdGlvbklkIjoicGJjXzMxNDI2MzU4MjMiLCJleHAiOjI1MjQ2MDQ0NjEsInJlZnJlc2hhYmxlIjp0cnVlfQ.UXgO3j-0BumcugrFjbd7j0M4MQvbrLggLlcu_YNGjoY",
			},
			BeforeTestFunc: func(t testing.TB, app *tests.TestApp, e *core.ServeEvent) {
				app.OnCollectionsImportRequest().BindFunc(func(e *core.CollectionsImportRequestEvent) error {
					original := e.App
					return e.App.RunInTransaction(func(txApp core.App) error {
						e.App = txApp
						defer func() { e.App = original }()

						if err := e.Next(); err != nil {
							return err
						}

						return e.BadRequestError("TX_ERROR", nil)
					})
				})
			},
			ExpectedStatus:  400,
			ExpectedEvents:  map[string]int{"OnCollectionsImportRequest": 1},
			ExpectedContent: []string{"TX_ERROR"},
		},
	}

	for _, scenario := range scenarios {
		scenario.Test(t)
	}
}

func TestCollectionsImportDryRunAndStalePlan(t *testing.T) {
	t.Parallel()

	testApp, err := tests.NewTestApp()
	if err != nil {
		t.Fatal(err)
	}
	defer testApp.Cleanup()

	// collection with records to delete
	toDelete := core.NewBaseCollection("api_to_delete")
	toDelete.Fields.Add(&core.TextField{Name: "title"})
	if err := testApp.Save(toDelete); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		rec := core.NewRecord(toDelete)
		rec.Set("title", "test")
		if err := testApp.Save(rec); err != nil {
			t.Fatal(err)
		}
	}

	// collections with a relation reference to test the FK dry-run behavior
	parent := core.NewBaseCollection("api_fk_parent")
	parent.Fields.Add(&core.TextField{Name: "name"})
	if err := testApp.Save(parent); err != nil {
		t.Fatal(err)
	}
	child := core.NewBaseCollection("api_fk_child")
	child.Fields.Add(&core.RelationField{Name: "rel", CollectionId: parent.Id})
	if err := testApp.Save(child); err != nil {
		t.Fatal(err)
	}

	// helper to generate an import body with all current non-system
	// collections except the specified ones
	importBodyExcluding := func(dryRun bool, excludeIds ...string) string {
		var collections []*core.Collection
		if err := testApp.CollectionQuery().All(&collections); err != nil {
			t.Fatal(err)
		}

		data := []map[string]any{}
		for _, c := range collections {
			if c.System || slices.Contains(excludeIds, c.Id) {
				continue
			}
			raw, err := json.Marshal(c)
			if err != nil {
				t.Fatal(err)
			}
			var m map[string]any
			if err := json.Unmarshal(raw, &m); err != nil {
				t.Fatal(err)
			}
			data = append(data, m)
		}

		rawData, err := json.Marshal(data)
		if err != nil {
			t.Fatal(err)
		}

		return `{"dryRun":` + strconv.FormatBool(dryRun) + `,"deleteMissing":true,"collections":` + string(rawData) + `}`
	}

	schemaVersion, err := testApp.CollectionsSchemaVersion()
	if err != nil {
		t.Fatal(err)
	}

	var collectionsBefore []*core.Collection
	if err := testApp.CollectionQuery().All(&collectionsBefore); err != nil {
		t.Fatal(err)
	}
	totalCollections := len(collectionsBefore)

	superuserToken := "eyJhbGciOiJIUzI1NiJ9.eyJpZCI6InN5d2JoZWNuaDQ2cmhtMCIsInR5cGUiOiJhdXRoIiwiY29sbGVjdGlvbklkIjoicGJjXzMxNDI2MzU4MjMiLCJleHAiOjI1MjQ2MDQ0NjEsInJlZnJlc2hhYmxlIjp0cnVlfQ.UXgO3j-0BumcugrFjbd7j0M4MQvbrLggLlcu_YNGjoY"
	headers := map[string]string{"Authorization": superuserToken}
	factory := func(t testing.TB) *tests.TestApp { return testApp }

	expectNoCollectionsChange := func(t testing.TB, app *tests.TestApp, res *http.Response) {
		var collections []*core.Collection
		if err := app.CollectionQuery().All(&collections); err != nil {
			t.Fatal(err)
		}
		if len(collections) != totalCollections {
			t.Fatalf("Expected %d collections, got %d", totalCollections, len(collections))
		}
	}

	scenarios := []tests.ApiScenario{
		{
			Name:   "dry-run create preview",
			Method: http.MethodPut,
			URL:    "/api/collections/import",
			Body: strings.NewReader(`{
				"dryRun": true,
				"collections": [
					{"name": "api_dryrun_new", "fields": [{"name": "test", "type": "text"}]}
				]
			}`),
			Headers:               headers,
			TestAppFactory:        factory,
			DisableTestAppCleanup: true,
			ExpectedStatus:        http.StatusOK,
			ExpectedContent: []string{
				`"schemaVersion":"` + schemaVersion + `"`,
				`"totalCreates":1`,
				`"totalUpdates":0`,
				`"totalDeletes":0`,
				`"totalRecordsAffected":0`,
				`"action":"create"`,
				`"name":"api_dryrun_new"`,
			},
			ExpectedEvents: map[string]int{
				"OnCollectionsImportRequest":     1,
				"OnCollectionAfterCreateSuccess": 0,
				"OnCollectionAfterDeleteSuccess": 0,
			},
			AfterTestFunc: func(t testing.TB, app *tests.TestApp, res *http.Response) {
				expectNoCollectionsChange(t, app, res)
				if _, err := app.FindCollectionByNameOrId("api_dryrun_new"); err == nil {
					t.Fatal("Expected api_dryrun_new to not exist after the dry-run")
				}
			},
		},
		{
			Name:                  "dry-run deleteMissing preview with data loss",
			Method:                http.MethodPut,
			URL:                   "/api/collections/import",
			Body:                  strings.NewReader(importBodyExcluding(true, toDelete.Id)),
			Headers:               headers,
			TestAppFactory:        factory,
			DisableTestAppCleanup: true,
			ExpectedStatus:        http.StatusOK,
			ExpectedContent: []string{
				`"totalCreates":0`,
				`"totalDeletes":1`,
				`"action":"delete"`,
				`"name":"api_to_delete"`,
				`"recordsCount":2`,
				`"totalRecordsAffected":2`,
			},
			ExpectedEvents: map[string]int{
				"OnCollectionsImportRequest":     1,
				"OnCollectionAfterCreateSuccess": 0,
				"OnCollectionAfterDeleteSuccess": 0,
				"OnRecordAfterDeleteSuccess":     0,
			},
			AfterTestFunc: func(t testing.TB, app *tests.TestApp, res *http.Response) {
				expectNoCollectionsChange(t, app, res)
				if total, err := app.CountRecords("api_to_delete"); err != nil || total != 2 {
					t.Fatalf("Expected api_to_delete to still have 2 records, got %d (%v)", total, err)
				}
			},
		},
		{
			Name:   "dry-run with invalid config",
			Method: http.MethodPut,
			URL:    "/api/collections/import",
			Body: strings.NewReader(`{
				"dryRun": true,
				"collections": [
					{"name": "api_dryrun_invalid", "fields": [{"name": "test", "type": "text", "min": -1}]}
				]
			}`),
			Headers:               headers,
			TestAppFactory:        factory,
			DisableTestAppCleanup: true,
			ExpectedStatus:        http.StatusBadRequest,
			ExpectedContent: []string{
				`"data":{`,
				`"collections":{"code":"validation_collections_import_failure"`,
			},
			ExpectedEvents: map[string]int{
				"OnCollectionsImportRequest":     1,
				"OnCollectionAfterCreateSuccess": 0,
			},
			AfterTestFunc: expectNoCollectionsChange,
		},
		{
			Name:                  "dry-run deleting a referenced collection predicts the failure",
			Method:                http.MethodPut,
			URL:                   "/api/collections/import",
			Body:                  strings.NewReader(importBodyExcluding(true, parent.Id)),
			Headers:               headers,
			TestAppFactory:        factory,
			DisableTestAppCleanup: true,
			ExpectedStatus:        http.StatusBadRequest,
			ExpectedContent: []string{
				`"collections":{"code":"validation_collections_import_failure"`,
				`api_fk_child`,
				`relation collection doesn't exist`,
			},
			ExpectedEvents: map[string]int{
				"OnCollectionsImportRequest":     1,
				"OnCollectionAfterDeleteSuccess": 0,
			},
			AfterTestFunc: func(t testing.TB, app *tests.TestApp, res *http.Response) {
				expectNoCollectionsChange(t, app, res)
				if _, err := app.FindCollectionByNameOrId("api_fk_parent"); err != nil {
					t.Fatalf("Expected api_fk_parent to still exist: %v", err)
				}
			},
		},
		{
			Name:   "execute with stale expectedSchemaVersion",
			Method: http.MethodPut,
			URL:    "/api/collections/import",
			Body: strings.NewReader(`{
				"expectedSchemaVersion": "stale_version",
				"collections": [
					{"name": "api_stale_new", "fields": [{"name": "test", "type": "text"}]}
				]
			}`),
			Headers:               headers,
			TestAppFactory:        factory,
			DisableTestAppCleanup: true,
			ExpectedStatus:        http.StatusConflict,
			ExpectedContent: []string{
				`"collections":{"code":"validation_stale_collections_import_plan"`,
			},
			ExpectedEvents: map[string]int{
				"OnCollectionsImportRequest":     1,
				"OnCollectionAfterCreateSuccess": 0,
			},
			AfterTestFunc: func(t testing.TB, app *tests.TestApp, res *http.Response) {
				expectNoCollectionsChange(t, app, res)
				if _, err := app.FindCollectionByNameOrId("api_stale_new"); err == nil {
					t.Fatal("Expected api_stale_new to not exist after the rejected import")
				}
			},
		},
		{
			Name:   "execute with matching expectedSchemaVersion",
			Method: http.MethodPut,
			URL:    "/api/collections/import",
			Body: strings.NewReader(`{
				"expectedSchemaVersion": "` + schemaVersion + `",
				"collections": [
					{"name": "api_exec_new", "fields": [{"name": "test", "type": "text"}]}
				]
			}`),
			Headers:               headers,
			TestAppFactory:        factory,
			DisableTestAppCleanup: true,
			ExpectedStatus:        http.StatusNoContent,
			ExpectedEvents: map[string]int{
				"OnCollectionsImportRequest":     1,
				"OnCollectionCreate":             1,
				"OnCollectionAfterCreateSuccess": 1,
			},
			AfterTestFunc: func(t testing.TB, app *tests.TestApp, res *http.Response) {
				if _, err := app.FindCollectionByNameOrId("api_exec_new"); err != nil {
					t.Fatalf("Expected api_exec_new to exist: %v", err)
				}
			},
		},
	}

	for _, scenario := range scenarios {
		scenario.Test(t)
	}
}
