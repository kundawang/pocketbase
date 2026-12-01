package core_test

import (
	"encoding/json/v2"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tests"
)

func TestImportCollections(t *testing.T) {
	t.Parallel()

	testApp, _ := tests.NewTestApp()
	defer testApp.Cleanup()

	var regularCollections []*core.Collection
	err := testApp.CollectionQuery().AndWhere(dbx.HashExp{"system": false}).All(&regularCollections)
	if err != nil {
		t.Fatal(err)
	}

	var systemCollections []*core.Collection
	err = testApp.CollectionQuery().AndWhere(dbx.HashExp{"system": true}).All(&systemCollections)
	if err != nil {
		t.Fatal(err)
	}

	totalRegularCollections := len(regularCollections)
	totalSystemCollections := len(systemCollections)
	totalCollections := totalRegularCollections + totalSystemCollections

	scenarios := []struct {
		name                   string
		data                   []map[string]any
		deleteMissing          bool
		expectError            bool
		expectCollectionsCount int
		afterTestFunc          func(testApp *tests.TestApp, resultCollections []*core.Collection)
	}{
		{
			name:                   "empty collections",
			data:                   []map[string]any{},
			expectError:            true,
			expectCollectionsCount: totalCollections,
		},
		{
			name: "minimal collection import (with missing system fields)",
			data: []map[string]any{
				{"name": "import_test1", "type": "auth"},
				{
					"name": "import_test2", "fields": []map[string]any{
						{"name": "test", "type": "text"},
					},
				},
			},
			deleteMissing:          false,
			expectError:            false,
			expectCollectionsCount: totalCollections + 2,
		},
		{
			name: "minimal collection import (trigger collection model validations)",
			data: []map[string]any{
				{"name": ""},
				{
					"name": "import_test2", "fields": []map[string]any{
						{"name": "test", "type": "text"},
					},
				},
			},
			deleteMissing:          false,
			expectError:            true,
			expectCollectionsCount: totalCollections,
		},
		{
			name: "minimal collection import (trigger field settings validation)",
			data: []map[string]any{
				{"name": "import_test", "fields": []map[string]any{{"name": "test", "type": "text", "min": -1}}},
			},
			deleteMissing:          false,
			expectError:            true,
			expectCollectionsCount: totalCollections,
		},
		{
			name: "new + update + delete (system collections delete should be ignored)",
			data: []map[string]any{
				{
					"id":   "wsmn24bux7wo113",
					"name": "demo",
					"fields": []map[string]any{
						{
							"id":       "_2hlxbmp",
							"name":     "title",
							"type":     "text",
							"system":   false,
							"required": true,
							"min":      3,
							"max":      nil,
							"pattern":  "",
						},
					},
					"indexes": []string{},
				},
				{
					"name": "import1",
					"fields": []map[string]any{
						{
							"name": "active",
							"type": "bool",
						},
					},
				},
			},
			deleteMissing:          true,
			expectError:            false,
			expectCollectionsCount: totalSystemCollections + 2,
		},
		{
			name: "test with deleteMissing: false",
			data: []map[string]any{
				{
					// "id":   "wsmn24bux7wo113", // test update with only name as identifier
					"name": "demo1",
					"fields": []map[string]any{
						{
							"id":       "_2hlxbmp",
							"name":     "title",
							"type":     "text",
							"system":   false,
							"required": true,
							"min":      3,
							"max":      nil,
							"pattern":  "",
						},
						{
							"id":       "_2hlxbmp",
							"name":     "field_with_duplicate_id",
							"type":     "text",
							"system":   false,
							"required": true,
							"unique":   false,
							"min":      4,
							"max":      nil,
							"pattern":  "",
						},
						{
							"id":   "abcd_import",
							"name": "new_field",
							"type": "text",
						},
					},
				},
				{
					"name": "new_import",
					"fields": []map[string]any{
						{
							"id":   "abcd_import",
							"name": "active",
							"type": "bool",
						},
					},
				},
			},
			deleteMissing:          false,
			expectError:            false,
			expectCollectionsCount: totalCollections + 1,
			afterTestFunc: func(testApp *tests.TestApp, resultCollections []*core.Collection) {
				expectedCollectionFields := map[string]int{
					core.CollectionNameAuthOrigins: 6,
					"nologin":                      10,
					"demo1":                        19,
					"demo2":                        5,
					"demo3":                        5,
					"demo4":                        16,
					"demo5":                        9,
					"new_import":                   2,
				}
				for name, expectedCount := range expectedCollectionFields {
					collection, err := testApp.FindCollectionByNameOrId(name)
					if err != nil {
						t.Fatal(err)
					}

					if totalFields := len(collection.Fields); totalFields != expectedCount {
						t.Errorf("Expected %d %q fields, got %d", expectedCount, collection.Name, totalFields)
					}
				}
			},
		},
	}

	for _, s := range scenarios {
		t.Run(s.name, func(t *testing.T) {
			testApp, _ := tests.NewTestApp()
			defer testApp.Cleanup()

			err := testApp.ImportCollections(s.data, s.deleteMissing)

			hasErr := err != nil
			if hasErr != s.expectError {
				t.Fatalf("Expected hasErr to be %v, got %v (%v)", s.expectError, hasErr, err)
			}

			// check collections count
			collections := []*core.Collection{}
			if err := testApp.CollectionQuery().All(&collections); err != nil {
				t.Fatal(err)
			}
			if len(collections) != s.expectCollectionsCount {
				t.Fatalf("Expected %d collections, got %d", s.expectCollectionsCount, len(collections))
			}

			if s.afterTestFunc != nil {
				s.afterTestFunc(testApp, collections)
			}
		})
	}
}

func TestImportCollectionsByMarshaledJSON(t *testing.T) {
	t.Parallel()

	testApp, _ := tests.NewTestApp()
	defer testApp.Cleanup()

	var regularCollections []*core.Collection
	err := testApp.CollectionQuery().AndWhere(dbx.HashExp{"system": false}).All(&regularCollections)
	if err != nil {
		t.Fatal(err)
	}

	var systemCollections []*core.Collection
	err = testApp.CollectionQuery().AndWhere(dbx.HashExp{"system": true}).All(&systemCollections)
	if err != nil {
		t.Fatal(err)
	}

	totalRegularCollections := len(regularCollections)
	totalSystemCollections := len(systemCollections)
	totalCollections := totalRegularCollections + totalSystemCollections

	scenarios := []struct {
		name                   string
		data                   string
		deleteMissing          bool
		expectError            bool
		expectCollectionsCount int
		afterTestFunc          func(testApp *tests.TestApp, resultCollections []*core.Collection)
	}{
		{
			name:                   "invalid json array",
			data:                   `{"test":123}`,
			expectError:            true,
			expectCollectionsCount: totalCollections,
		},
		{
			name: "new + update + delete (system collections delete should be ignored)",
			data: `[
				{
					"id":   "wsmn24bux7wo113",
					"name": "demo",
					"fields": [
						{
							"id":       "_2hlxbmp",
							"name":     "title",
							"type":     "text",
							"system":   false,
							"required": true,
							"min":      3,
							"max":      null,
							"pattern":  ""
						}
					],
					"indexes": []
				},
				{
					"name": "import1",
					"fields": [
						{
							"name": "active",
							"type": "bool"
						}
					]
				}
			]`,
			deleteMissing:          true,
			expectError:            false,
			expectCollectionsCount: totalSystemCollections + 2,
		},
	}

	for _, s := range scenarios {
		t.Run(s.name, func(t *testing.T) {
			testApp, _ := tests.NewTestApp()
			defer testApp.Cleanup()

			err := testApp.ImportCollectionsByMarshaledJSON([]byte(s.data), s.deleteMissing)

			hasErr := err != nil
			if hasErr != s.expectError {
				t.Fatalf("Expected hasErr to be %v, got %v (%v)", s.expectError, hasErr, err)
			}

			// check collections count
			collections := []*core.Collection{}
			if err := testApp.CollectionQuery().All(&collections); err != nil {
				t.Fatal(err)
			}
			if len(collections) != s.expectCollectionsCount {
				t.Fatalf("Expected %d collections, got %d", s.expectCollectionsCount, len(collections))
			}

			if s.afterTestFunc != nil {
				s.afterTestFunc(testApp, collections)
			}
		})
	}
}

func TestImportCollectionsUpdateRules(t *testing.T) {
	t.Parallel()

	scenarios := []struct {
		name          string
		data          map[string]any
		deleteMissing bool
	}{
		{
			"extend existing by name (without deleteMissing)",
			map[string]any{"name": "clients", "authToken": map[string]any{"duration": 100}, "fields": []map[string]any{{"name": "test", "type": "text"}}},
			false,
		},
		{
			"extend existing by id (without deleteMissing)",
			map[string]any{"id": "v851q4r790rhknl", "authToken": map[string]any{"duration": 100}, "fields": []map[string]any{{"name": "test", "type": "text"}}},
			false,
		},
		{
			"extend with delete missing",
			map[string]any{
				"id":           "v851q4r790rhknl",
				"authToken":    map[string]any{"duration": 100},
				"fields":       []map[string]any{{"name": "test", "type": "text"}},
				"passwordAuth": map[string]any{"identityFields": []string{"email"}},
				"indexes": []string{
					// min required system fields indexes
					"CREATE UNIQUE INDEX `_v851q4r790rhknl_email_idx` ON `clients` (email) WHERE email != ''",
					"CREATE UNIQUE INDEX `_v851q4r790rhknl_tokenKey_idx` ON `clients` (tokenKey)",
				},
			},
			true,
		},
	}

	for _, s := range scenarios {
		t.Run(s.name, func(t *testing.T) {
			testApp, _ := tests.NewTestApp()
			defer testApp.Cleanup()

			beforeCollection, err := testApp.FindCollectionByNameOrId("clients")
			if err != nil {
				t.Fatal(err)
			}

			err = testApp.ImportCollections([]map[string]any{s.data}, s.deleteMissing)
			if err != nil {
				t.Fatal(err)
			}

			afterCollection, err := testApp.FindCollectionByNameOrId("clients")
			if err != nil {
				t.Fatal(err)
			}

			if afterCollection.AuthToken.Duration != 100 {
				t.Fatalf("Expected AuthToken duration to be %d, got %d", 100, afterCollection.AuthToken.Duration)
			}
			if beforeCollection.AuthToken.Secret != afterCollection.AuthToken.Secret {
				t.Fatalf("Expected AuthToken secrets to remain the same, got\n%q\nVS\n%q", beforeCollection.AuthToken.Secret, afterCollection.AuthToken.Secret)
			}
			if beforeCollection.Name != afterCollection.Name {
				t.Fatalf("Expected Name to remain the same, got\n%q\nVS\n%q", beforeCollection.Name, afterCollection.Name)
			}
			if beforeCollection.Id != afterCollection.Id {
				t.Fatalf("Expected Id to remain the same, got\n%q\nVS\n%q", beforeCollection.Id, afterCollection.Id)
			}

			if !s.deleteMissing {
				totalExpectedFields := len(beforeCollection.Fields) + 1
				if v := len(afterCollection.Fields); v != totalExpectedFields {
					t.Fatalf("Expected %d total fields, got %d", totalExpectedFields, v)
				}

				if afterCollection.Fields.GetByName("test") == nil {
					t.Fatalf("Missing new field %q", "test")
				}

				// ensure that the old fields still exist
				oldFields := beforeCollection.Fields.FieldNames()
				for _, name := range oldFields {
					if afterCollection.Fields.GetByName(name) == nil {
						t.Fatalf("Missing expected old field %q", name)
					}
				}
			} else {
				totalExpectedFields := 1
				for _, f := range beforeCollection.Fields {
					if f.GetSystem() {
						totalExpectedFields++
					}
				}

				if v := len(afterCollection.Fields); v != totalExpectedFields {
					t.Fatalf("Expected %d total fields, got %d", totalExpectedFields, v)
				}

				if afterCollection.Fields.GetByName("test") == nil {
					t.Fatalf("Missing new field %q", "test")
				}

				// ensure that the old system fields still exist
				for _, f := range beforeCollection.Fields {
					if f.GetSystem() && afterCollection.Fields.GetByName(f.GetName()) == nil {
						t.Fatalf("Missing expected old field %q", f.GetName())
					}
				}
			}
		})
	}
}

func TestImportCollectionsCreateRules(t *testing.T) {
	t.Parallel()

	testApp, _ := tests.NewTestApp()
	defer testApp.Cleanup()

	err := testApp.ImportCollections([]map[string]any{
		{"name": "new_test", "type": "auth", "authToken": map[string]any{"duration": 123}, "fields": []map[string]any{{"name": "test", "type": "text"}}},
	}, false)
	if err != nil {
		t.Fatal(err)
	}

	collection, err := testApp.FindCollectionByNameOrId("new_test")
	if err != nil {
		t.Fatal(err)
	}

	raw, err := json.Marshal(collection, json.Deterministic(true))
	if err != nil {
		t.Fatal(err)
	}
	rawStr := string(raw)

	expectedParts := []string{
		`"name":"new_test"`,
		`"fields":[`,
		`"name":"id"`,
		`"name":"email"`,
		`"name":"tokenKey"`,
		`"name":"password"`,
		`"name":"test"`,
		`"indexes":[`,
		`CREATE UNIQUE INDEX`,
		`"duration":123`,
	}

	for _, part := range expectedParts {
		if !strings.Contains(rawStr, part) {
			t.Errorf("Missing %q in\n%s", part, rawStr)
		}
	}
}

func TestPlanCollectionsImport(t *testing.T) {
	t.Parallel()

	t.Run("create, update, delete and data loss preview without side effects", func(t *testing.T) {
		testApp, _ := tests.NewTestApp()
		defer testApp.Cleanup()

		// collection to delete with records
		toDelete := core.NewBaseCollection("plan_delete")
		toDelete.Fields.Add(&core.TextField{Name: "title"})
		if err := testApp.Save(toDelete); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 3; i++ {
			rec := core.NewRecord(toDelete)
			rec.Set("title", "test")
			if err := testApp.Save(rec); err != nil {
				t.Fatal(err)
			}
		}

		// collection to update (drop a field, retype a field via drop+re-add, rename a field, add a field)
		toUpdate := core.NewBaseCollection("plan_update")
		toUpdate.Fields.Add(
			&core.TextField{Name: "keep"},
			&core.TextField{Name: "drop_me"},
			&core.TextField{Name: "retype"},
			&core.TextField{Name: "rename_me"},
		)
		if err := testApp.Save(toUpdate); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 2; i++ {
			rec := core.NewRecord(toUpdate)
			rec.Set("drop_me", "value")
			rec.Set("retype", "123")
			if err := testApp.Save(rec); err != nil {
				t.Fatal(err)
			}
		}
		// record with empty drop_me and retype values
		if err := testApp.Save(core.NewRecord(toUpdate)); err != nil {
			t.Fatal(err)
		}

		// refetch to load the autogenerated field ids
		toUpdate, err := testApp.FindCollectionByNameOrId("plan_update")
		if err != nil {
			t.Fatal(err)
		}
		fieldIds := map[string]string{}
		for _, f := range toUpdate.Fields {
			fieldIds[f.GetName()] = f.GetId()
		}

		versionBefore, err := testApp.CollectionsSchemaVersion()
		if err != nil {
			t.Fatal(err)
		}

		cachedBefore := testApp.Store().Get(core.StoreKeyCachedCollections)

		var collectionsBefore []*core.Collection
		if err := testApp.CollectionQuery().All(&collectionsBefore); err != nil {
			t.Fatal(err)
		}

		// import the current collections state as-is, except:
		// - "plan_delete" which is excluded and should be marked for deletion
		// - "plan_update" which is replaced with the modified config below
		// - "plan_new" which is a new collection
		importData := currentCollectionsImportData(t, testApp, toDelete.Id, toUpdate.Id)
		importData = append(importData,
			map[string]any{
				"id": toUpdate.Id,
				"fields": []map[string]any{
					{"id": fieldIds["keep"], "name": "keep", "type": "text"},
					{"id": fieldIds["rename_me"], "name": "renamed", "type": "text"},
					// re-add "retype" with a new id and type (the old column is dropped)
					{"name": "retype", "type": "number"},
					{"name": "added", "type": "bool"},
				},
			},
			map[string]any{
				"name":   "plan_new",
				"fields": []map[string]any{{"name": "test", "type": "text"}},
			},
		)

		plan, err := testApp.PlanCollectionsImport(importData, true)
		if err != nil {
			t.Fatal(err)
		}

		if plan.SchemaVersion != versionBefore {
			t.Fatalf("Expected plan schema version %q, got %q", versionBefore, plan.SchemaVersion)
		}

		if !plan.DeleteMissing {
			t.Fatal("Expected plan DeleteMissing to be true")
		}

		if plan.TotalCreates != 1 || plan.TotalUpdates != 1 || plan.TotalDeletes != 1 {
			t.Fatalf("Expected 1 create, 1 update and 1 delete, got %d, %d, %d", plan.TotalCreates, plan.TotalUpdates, plan.TotalDeletes)
		}

		if len(plan.Items) != 3 {
			t.Fatalf("Expected 3 plan items, got %d", len(plan.Items))
		}

		// the deletes should be listed first (the same order the regular import applies them)
		if plan.Items[0].Action != core.CollectionsImportPlanActionDelete {
			t.Fatalf("Expected the first plan item to be a delete, got %q", plan.Items[0].Action)
		}

		itemsByName := map[string]*core.CollectionsImportPlanItem{}
		for _, item := range plan.Items {
			itemsByName[item.Name] = item
		}

		// delete item
		deleteItem := itemsByName["plan_delete"]
		if deleteItem == nil {
			t.Fatal("Missing delete plan item for plan_delete")
		}
		if deleteItem.Action != core.CollectionsImportPlanActionDelete {
			t.Fatalf("Expected delete action, got %q", deleteItem.Action)
		}
		if deleteItem.RecordsCount != 3 {
			t.Fatalf("Expected 3 records to be deleted, got %d", deleteItem.RecordsCount)
		}

		// update item
		updateItem := itemsByName["plan_update"]
		if updateItem == nil {
			t.Fatal("Missing update plan item for plan_update")
		}
		if updateItem.Action != core.CollectionsImportPlanActionUpdate {
			t.Fatalf("Expected update action, got %q", updateItem.Action)
		}
		if len(updateItem.AddedFields) != 2 || updateItem.AddedFields[0].Name != "retype" || updateItem.AddedFields[1].Name != "added" {
			t.Fatalf("Expected 2 added fields (retype, added), got %+v", updateItem.AddedFields)
		}
		if updateItem.AddedFields[0].DataLoss || updateItem.AddedFields[1].DataLoss {
			t.Fatalf("Expected no data loss for the added fields, got %+v", updateItem.AddedFields)
		}
		if len(updateItem.RemovedFields) != 2 || updateItem.RemovedFields[0].Name != "drop_me" || updateItem.RemovedFields[1].Name != "retype" {
			t.Fatalf("Expected 2 removed fields (drop_me, retype), got %+v", updateItem.RemovedFields)
		}
		for _, removed := range updateItem.RemovedFields {
			if !removed.DataLoss || removed.AffectedRecords != 2 {
				t.Fatalf("Expected removed field %q data loss with 2 affected records, got %+v", removed.Name, removed)
			}
		}
		if len(updateItem.ChangedFields) != 1 || updateItem.ChangedFields[0].Name != "renamed" {
			t.Fatalf("Expected 1 changed field %q, got %+v", "renamed", updateItem.ChangedFields)
		}
		if changed := updateItem.ChangedFields[0]; changed.DataLoss || changed.AffectedRecords != 0 {
			t.Fatalf("Expected no data loss for the renamed field, got %+v", changed)
		}

		// create item
		createItem := itemsByName["plan_new"]
		if createItem == nil {
			t.Fatal("Missing create plan item for plan_new")
		}
		if createItem.Action != core.CollectionsImportPlanActionCreate {
			t.Fatalf("Expected create action, got %q", createItem.Action)
		}
		if len(createItem.AddedFields) == 0 {
			t.Fatal("Expected the create item to list the new collection fields")
		}

		// total data loss: 3 deleted records + 2 drop_me values + 2 retype values
		if expected := int64(7); plan.TotalRecordsAffected != expected {
			t.Fatalf("Expected %d total affected records, got %d", expected, plan.TotalRecordsAffected)
		}

		// ---
		// ensure that the dry-run hasn't persisted anything

		var collectionsAfter []*core.Collection
		if err := testApp.CollectionQuery().All(&collectionsAfter); err != nil {
			t.Fatal(err)
		}
		if len(collectionsAfter) != len(collectionsBefore) {
			t.Fatalf("Expected the collections count to remain %d, got %d", len(collectionsBefore), len(collectionsAfter))
		}

		if _, err := testApp.FindCollectionByNameOrId("plan_delete"); err != nil {
			t.Fatalf("Expected plan_delete to still exist: %v", err)
		}
		if total, err := testApp.CountRecords("plan_delete"); err != nil || total != 3 {
			t.Fatalf("Expected plan_delete to still have 3 records, got %d (%v)", total, err)
		}

		updated, err := testApp.FindCollectionByNameOrId("plan_update")
		if err != nil {
			t.Fatal(err)
		}
		if f := updated.Fields.GetByName("drop_me"); f == nil || f.Type() != "text" {
			t.Fatalf("Expected plan_update to still have the text drop_me field, got %+v", f)
		}
		if f := updated.Fields.GetByName("retype"); f == nil || f.Type() != "text" {
			t.Fatalf("Expected plan_update to still have the text retype field, got %+v", f)
		}

		if _, err := testApp.FindCollectionByNameOrId("plan_new"); err == nil {
			t.Fatal("Expected plan_new to not exist")
		}

		// the schema version should be unchanged
		versionAfter, err := testApp.CollectionsSchemaVersion()
		if err != nil {
			t.Fatal(err)
		}
		if versionAfter != versionBefore {
			t.Fatalf("Expected the schema version to remain %q, got %q", versionBefore, versionAfter)
		}

		// the cached collections should be restored to their original state
		cachedAfter := testApp.Store().Get(core.StoreKeyCachedCollections)
		rawBefore, _ := json.Marshal(cachedBefore, json.Deterministic(true))
		rawAfter, _ := json.Marshal(cachedAfter, json.Deterministic(true))
		if string(rawBefore) != string(rawAfter) {
			t.Fatalf("Expected the cached collections to remain unchanged, got\n%s\nvs\n%s", rawBefore, rawAfter)
		}
	})

	t.Run("invalid config returns the same validation error as the regular import", func(t *testing.T) {
		testApp, _ := tests.NewTestApp()
		defer testApp.Cleanup()

		var collectionsBefore []*core.Collection
		if err := testApp.CollectionQuery().All(&collectionsBefore); err != nil {
			t.Fatal(err)
		}

		data := []map[string]any{
			{"name": "import_test", "fields": []map[string]any{{"name": "test", "type": "text", "min": -1}}},
		}

		plan, planErr := testApp.PlanCollectionsImport(data, false)
		if planErr == nil {
			t.Fatalf("Expected dry-run error, got plan %+v", plan)
		}

		importErr := testApp.ImportCollections(data, false)
		if importErr == nil {
			t.Fatal("Expected regular import error, got nil")
		}

		if planErr.Error() != importErr.Error() {
			t.Fatalf("Expected the dry-run and the regular import to return the same error, got\n%q\nvs\n%q", planErr, importErr)
		}

		var collectionsAfter []*core.Collection
		if err := testApp.CollectionQuery().All(&collectionsAfter); err != nil {
			t.Fatal(err)
		}
		if len(collectionsAfter) != len(collectionsBefore) {
			t.Fatalf("Expected the collections count to remain %d, got %d", len(collectionsBefore), len(collectionsAfter))
		}
	})

	t.Run("relation references between deleted collections", func(t *testing.T) {
		testApp, _ := tests.NewTestApp()
		defer testApp.Cleanup()

		parent := core.NewBaseCollection("plan_fk_parent")
		parent.Fields.Add(&core.TextField{Name: "name"})
		if err := testApp.Save(parent); err != nil {
			t.Fatal(err)
		}

		child := core.NewBaseCollection("plan_fk_child")
		child.Fields.Add(&core.RelationField{Name: "rel", CollectionId: parent.Id})
		if err := testApp.Save(child); err != nil {
			t.Fatal(err)
		}

		// resave the parent to ensure that it is ordered after the child
		// (aka. the child will be deleted first)
		if err := testApp.Save(parent); err != nil {
			t.Fatal(err)
		}

		// dry-run deleting both collections
		importData := currentCollectionsImportData(t, testApp, parent.Id, child.Id)

		plan, err := testApp.PlanCollectionsImport(importData, true)
		if err != nil {
			t.Fatal(err)
		}

		itemsByName := map[string]*core.CollectionsImportPlanItem{}
		for _, item := range plan.Items {
			itemsByName[item.Name] = item
		}

		parentItem := itemsByName["plan_fk_parent"]
		if parentItem == nil || parentItem.Action != core.CollectionsImportPlanActionDelete {
			t.Fatalf("Missing delete plan item for plan_fk_parent: %+v", parentItem)
		}
		if len(parentItem.ReferencedBy) != 1 || parentItem.ReferencedBy[0] != "plan_fk_child.rel" {
			t.Fatalf("Expected plan_fk_parent to be referenced by plan_fk_child.rel, got %v", parentItem.ReferencedBy)
		}

		if itemsByName["plan_fk_child"] == nil {
			t.Fatal("Missing delete plan item for plan_fk_child")
		}

		// both collections should still exist after the dry-run
		for _, name := range []string{"plan_fk_parent", "plan_fk_child"} {
			if _, err := testApp.FindCollectionByNameOrId(name); err != nil {
				t.Fatalf("Expected %s to still exist: %v", name, err)
			}
		}

		// dry-run deleting only the parent should fail the same way as the regular import
		// (the kept child collection has a relation field referencing the deleted parent)
		importData = currentCollectionsImportData(t, testApp, parent.Id)

		_, planErr := testApp.PlanCollectionsImport(importData, true)
		if planErr == nil {
			t.Fatal("Expected dry-run error when deleting a referenced collection, got nil")
		}
		if !strings.Contains(planErr.Error(), "plan_fk_child") || !strings.Contains(planErr.Error(), "relation collection doesn't exist") {
			t.Fatalf("Expected relation reference validation error, got %v", planErr)
		}

		importErr := testApp.ImportCollections(importData, true)
		if importErr == nil {
			t.Fatal("Expected regular import error when deleting a referenced collection, got nil")
		}
		if planErr.Error() != importErr.Error() {
			t.Fatalf("Expected the dry-run and the regular import to return the same error, got\n%q\nvs\n%q", planErr, importErr)
		}

		// the failed dry-run shouldn't have persisted the other deletes
		if _, err := testApp.FindCollectionByNameOrId("plan_fk_child"); err != nil {
			t.Fatalf("Expected plan_fk_child to still exist after the failed dry-run: %v", err)
		}
	})
}

func TestImportCollectionsWithOptionsSchemaVersionCheck(t *testing.T) {
	t.Parallel()

	testApp, _ := tests.NewTestApp()
	defer testApp.Cleanup()

	importData := []map[string]any{
		{"name": "stale_test", "fields": []map[string]any{{"name": "test", "type": "text"}}},
	}

	plan, err := testApp.PlanCollectionsImport(importData, false)
	if err != nil {
		t.Fatal(err)
	}

	// simulate another admin changing the collections schema after the plan was generated
	otherAdminChange := core.NewBaseCollection("other_admin_change")
	if err := testApp.Save(otherAdminChange); err != nil {
		t.Fatal(err)
	}

	// executing with the stale plan version should be rejected
	err = testApp.ImportCollectionsWithOptions(importData, core.ImportCollectionsOptions{
		ExpectedSchemaVersion: plan.SchemaVersion,
	})
	if !errors.Is(err, core.ErrStaleCollectionsImportPlan) {
		t.Fatalf("Expected ErrStaleCollectionsImportPlan, got %v", err)
	}

	// the rejected import shouldn't have persisted anything
	if _, err := testApp.FindCollectionByNameOrId("stale_test"); err == nil {
		t.Fatal("Expected stale_test to not exist after the rejected import")
	}

	// executing with a fresh version should succeed
	freshVersion, err := testApp.CollectionsSchemaVersion()
	if err != nil {
		t.Fatal(err)
	}
	if freshVersion == plan.SchemaVersion {
		t.Fatal("Expected the schema version to change after the other admin change")
	}

	err = testApp.ImportCollectionsWithOptions(importData, core.ImportCollectionsOptions{
		ExpectedSchemaVersion: freshVersion,
	})
	if err != nil {
		t.Fatalf("Expected the import with a fresh version to succeed, got %v", err)
	}
	if _, err := testApp.FindCollectionByNameOrId("stale_test"); err != nil {
		t.Fatalf("Expected stale_test to exist: %v", err)
	}

	// executing without a version should remain backward compatible
	err = testApp.ImportCollectionsWithOptions(
		[]map[string]any{{"name": "no_version_check", "fields": []map[string]any{{"name": "test", "type": "text"}}}},
		core.ImportCollectionsOptions{},
	)
	if err != nil {
		t.Fatalf("Expected the import without version to succeed, got %v", err)
	}
	if _, err := testApp.FindCollectionByNameOrId("no_version_check"); err != nil {
		t.Fatalf("Expected no_version_check to exist: %v", err)
	}
}

func TestImportCollectionsConcurrentSchemaChange(t *testing.T) {
	t.Parallel()

	testApp, _ := tests.NewTestApp()
	defer testApp.Cleanup()

	dataA := []map[string]any{
		{"name": "concurrent_a", "fields": []map[string]any{{"name": "test", "type": "text"}}},
	}
	dataB := []map[string]any{
		{"name": "concurrent_b", "fields": []map[string]any{{"name": "test", "type": "text"}}},
	}

	// both admins generate their plans based on the same schema version
	planA, err := testApp.PlanCollectionsImport(dataA, false)
	if err != nil {
		t.Fatal(err)
	}
	planB, err := testApp.PlanCollectionsImport(dataB, false)
	if err != nil {
		t.Fatal(err)
	}
	if planA.SchemaVersion != planB.SchemaVersion {
		t.Fatalf("Expected both plans to have the same schema version, got %q and %q", planA.SchemaVersion, planB.SchemaVersion)
	}

	// both admins execute their plans concurrently
	errs := make([]error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		errs[0] = testApp.ImportCollectionsWithOptions(dataA, core.ImportCollectionsOptions{
			ExpectedSchemaVersion: planA.SchemaVersion,
		})
	}()
	go func() {
		defer wg.Done()
		errs[1] = testApp.ImportCollectionsWithOptions(dataB, core.ImportCollectionsOptions{
			ExpectedSchemaVersion: planB.SchemaVersion,
		})
	}()
	wg.Wait()

	// exactly one of the concurrent imports should succeed
	successes := 0
	for _, err := range errs {
		if err == nil {
			successes++
		}
	}
	if successes != 1 {
		t.Fatalf("Expected exactly one successful concurrent import, got %d (errors: %v)", successes, errs)
	}
}

// currentCollectionsImportData returns the current app collections serialized
// as import data, excluding the collections with the specified ids.
func currentCollectionsImportData(t *testing.T, app *tests.TestApp, excludeIds ...string) []map[string]any {
	t.Helper()

	var collections []*core.Collection
	if err := app.CollectionQuery().All(&collections); err != nil {
		t.Fatal(err)
	}

	result := make([]map[string]any, 0, len(collections))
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

		result = append(result, m)
	}

	return result
}
