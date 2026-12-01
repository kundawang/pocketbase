package core

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"

	"github.com/pocketbase/dbx"
	validation "github.com/pocketbase/ozzo-validation/v4"
	"github.com/spf13/cast"
)

// ErrStaleCollectionsImportPlan is returned when a collections import is
// executed with an expected schema version that doesn't match the current
// one (aka. the collections schema was changed after the plan was generated).
var ErrStaleCollectionsImportPlan = errors.New("stale collections import plan")

// errDryRunCollectionsImportRollback is a sentinel error used to force
// a rollback of the dry-run collections import transaction.
var errDryRunCollectionsImportRollback = errors.New("dry-run collections import rollback")

// ImportCollectionsOptions defines the supported [BaseApp.ImportCollectionsWithOptions] options.
type ImportCollectionsOptions struct {
	// DeleteMissing indicates whether ALL NON-SYSTEM COLLECTIONS AND SCHEMA FIELDS,
	// that are not present in the imported configuration, will be deleted
	// (this includes their related records data).
	DeleteMissing bool

	// ExpectedSchemaVersion, when non-empty, requires the current collections
	// schema version (see [BaseApp.CollectionsSchemaVersion]) to match it,
	// otherwise the import is rejected with [ErrStaleCollectionsImportPlan].
	//
	// It is usually set to the schema version of a previously generated
	// dry-run plan (see [BaseApp.PlanCollectionsImport]) to ensure that
	// the executed import operates on the same schema state the plan
	// was previewed against.
	ExpectedSchemaVersion string
}

// Collections import plan related action constants.
const (
	CollectionsImportPlanActionCreate = "create"
	CollectionsImportPlanActionUpdate = "update"
	CollectionsImportPlanActionDelete = "delete"
)

// CollectionsImportPlanFieldChange describes a single collection field change
// that a collections import would apply.
type CollectionsImportPlanFieldChange struct {
	Id           string `json:"id"`
	Name         string `json:"name"`
	Type         string `json:"type"`
	PreviousType string `json:"previousType,omitempty"`

	// DataLoss indicates whether applying the change would discard
	// existing records data (eg. dropped or retyped column).
	DataLoss bool `json:"dataLoss"`

	// AffectedRecords is the number of existing records with a non-empty
	// value for the field (only set when DataLoss is true).
	AffectedRecords int64 `json:"affectedRecords,omitempty"`
}

// CollectionsImportPlanItem describes a single collection change
// that a collections import would apply.
type CollectionsImportPlanItem struct {
	Id     string `json:"id"`
	Name   string `json:"name"`
	Type   string `json:"type"`
	System bool   `json:"system"`

	// Action is one of the CollectionsImportPlanAction* constants.
	Action string `json:"action"`

	// update action details
	AddedFields   []*CollectionsImportPlanFieldChange `json:"addedFields,omitempty"`
	RemovedFields []*CollectionsImportPlanFieldChange `json:"removedFields,omitempty"`
	ChangedFields []*CollectionsImportPlanFieldChange `json:"changedFields,omitempty"`

	// delete action details

	// RecordsCount is the number of records that would be deleted
	// together with the collection (always 0 for view collections).
	RecordsCount int64 `json:"recordsCount,omitempty"`

	// ReferencedBy lists the currently existing relation field references
	// to the deleted collection in "collectionName.fieldName" format.
	//
	// NB! References from collections that are not part of the import
	// (aka. that will remain after the import) will cause the import to fail,
	// the same way as the regular import would.
	ReferencedBy []string `json:"referencedBy,omitempty"`
}

// CollectionsImportPlan describes the changes a collections import
// would apply without actually persisting them.
//
// The Items are listed in the same dependency order in which the
// regular import applies them (deletes first, then the upserts).
type CollectionsImportPlan struct {
	// SchemaVersion is the collections schema version the plan was
	// generated against (see [BaseApp.CollectionsSchemaVersion]).
	SchemaVersion string `json:"schemaVersion"`

	DeleteMissing bool                         `json:"deleteMissing"`
	Items         []*CollectionsImportPlanItem `json:"items"`

	TotalCreates int `json:"totalCreates"`
	TotalUpdates int `json:"totalUpdates"`
	TotalDeletes int `json:"totalDeletes"`

	// TotalRecordsAffected is the total number of existing records
	// that would lose data (deleted collections records plus records
	// with non-empty values in dropped or retyped fields).
	TotalRecordsAffected int64 `json:"totalRecordsAffected"`
}

// CollectionsSchemaVersion returns a hash representing the current
// collections schema state.
//
// Any collections change (create, update or delete) produces a different
// version, allowing stale import plans to be detected.
func (app *BaseApp) CollectionsSchemaVersion() (string, error) {
	collections := []*Collection{}
	if err := app.CollectionQuery().OrderBy("id ASC").All(&collections); err != nil {
		return "", err
	}

	hash := sha256.New()
	for _, c := range collections {
		raw, err := json.Marshal(c, json.Deterministic(true))
		if err != nil {
			return "", err
		}
		hash.Write(raw)
		hash.Write([]byte{0})
	}

	return hex.EncodeToString(hash.Sum(nil)), nil
}

// ImportCollectionsByMarshaledJSON is the same as [ImportCollections]
// but accept marshaled json array as import data (usually used for the autogenerated snapshots).
func (app *BaseApp) ImportCollectionsByMarshaledJSON(rawSliceOfMaps []byte, deleteMissing bool) error {
	data := []map[string]any{}

	err := json.Unmarshal(rawSliceOfMaps, &data)
	if err != nil {
		return err
	}

	return app.ImportCollections(data, deleteMissing)
}

// ImportCollections imports the provided collections data in a single transaction.
//
// For existing matching collections, the imported data is unmarshaled on top of the existing model.
//
// NB! If deleteMissing is true, ALL NON-SYSTEM COLLECTIONS AND SCHEMA FIELDS,
// that are not present in the imported configuration, WILL BE DELETED
// (this includes their related records data).
func (app *BaseApp) ImportCollections(toImport []map[string]any, deleteMissing bool) error {
	return app.ImportCollectionsWithOptions(toImport, ImportCollectionsOptions{DeleteMissing: deleteMissing})
}

// ImportCollectionsWithOptions is the same as [ImportCollections] but
// allows specifying additional import options.
//
// If opts.ExpectedSchemaVersion is non-empty and doesn't match the current
// collections schema version, the import is rejected with
// [ErrStaleCollectionsImportPlan] and no changes are persisted.
func (app *BaseApp) ImportCollectionsWithOptions(toImport []map[string]any, opts ImportCollectionsOptions) error {
	importedCollections, err := app.prepareImportCollections(toImport, opts.DeleteMissing)
	if err != nil {
		return err
	}

	return app.RunInTransaction(func(txApp App) error {
		if opts.ExpectedSchemaVersion != "" {
			version, err := txApp.CollectionsSchemaVersion()
			if err != nil {
				return err
			}
			if version != opts.ExpectedSchemaVersion {
				return fmt.Errorf(
					"%w: the collections schema has changed after the plan was generated (expected version %s, got %s)",
					ErrStaleCollectionsImportPlan, opts.ExpectedSchemaVersion, version,
				)
			}
		}

		return executeCollectionsImport(txApp, importedCollections, opts.DeleteMissing, nil)
	})
}

// PlanCollectionsImport performs a dry-run collections import and returns
// a plan with the changes (creates, updates, deletes and the potential
// data loss) that the equivalent regular import would apply.
//
// The dry-run uses the same normalization, dependency order and validations
// as the regular import, but everything is executed in a transaction that
// is always rolled back, so no database, migrations or cache changes are persisted.
//
// The returned plan includes the schema version it was generated against.
// It can be passed as [ImportCollectionsOptions.ExpectedSchemaVersion] when
// later executing the import to ensure that the schema hasn't changed in
// the meantime (eg. by another admin).
func (app *BaseApp) PlanCollectionsImport(toImport []map[string]any, deleteMissing bool) (*CollectionsImportPlan, error) {
	importedCollections, err := app.prepareImportCollections(toImport, deleteMissing)
	if err != nil {
		return nil, err
	}

	// snapshot the cached collections so that the cache can be restored
	// to its original state after the dry-run transaction rollback
	cached, hasCached := app.Store().GetOk(StoreKeyCachedCollections)
	defer func() {
		if hasCached {
			app.Store().Set(StoreKeyCachedCollections, cached)
		} else {
			app.Store().Remove(StoreKeyCachedCollections)
		}
	}()

	plan := &CollectionsImportPlan{
		DeleteMissing: deleteMissing,
		Items:         []*CollectionsImportPlanItem{},
	}

	err = app.RunInTransaction(func(txApp App) error {
		version, err := txApp.CollectionsSchemaVersion()
		if err != nil {
			return err
		}
		plan.SchemaVersion = version

		if err := executeCollectionsImport(txApp, importedCollections, deleteMissing, plan); err != nil {
			return err
		}

		return errDryRunCollectionsImportRollback
	})
	if err != nil && !errors.Is(err, errDryRunCollectionsImportRollback) {
		return nil, err
	}

	return plan, nil
}

// prepareImportCollections normalizes the raw imported collections data and
// returns the resolved collection models ordered by their dependency
// (views last since the view query could depend on some of the other collections).
//
// This method is shared between the regular and the dry-run import to ensure
// that both operate on the exact same normalized collections state.
func (app *BaseApp) prepareImportCollections(toImport []map[string]any, deleteMissing bool) ([]*Collection, error) {
	if len(toImport) == 0 {
		// prevent accidentally deleting all collections
		return nil, errors.New("no collections to import")
	}

	importedCollections := make([]*Collection, len(toImport))
	mappedImported := make(map[string]*Collection, len(toImport))

	// normalize imported collections data to ensure that all
	// collection fields are present and properly initialized
	for i, data := range toImport {
		var imported *Collection

		identifier := cast.ToString(data["id"])
		if identifier == "" {
			identifier = cast.ToString(data["name"])
		}

		existing, err := app.FindCollectionByNameOrId(identifier)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}

		if existing != nil {
			// refetch for deep copy
			imported, err = app.FindCollectionByNameOrId(existing.Id)
			if err != nil {
				return nil, err
			}

			// ensure that the fields will be cleared
			if data["fields"] == nil && deleteMissing {
				data["fields"] = []map[string]any{}
			}

			rawData, err := json.Marshal(data)
			if err != nil {
				return nil, err
			}

			// load the imported data
			err = json.Unmarshal(rawData, imported)
			if err != nil {
				return nil, err
			}

			// extend with the existing fields if necessary
			for _, f := range existing.Fields {
				if !f.GetSystem() && deleteMissing {
					continue
				}
				if imported.Fields.GetById(f.GetId()) == nil {
					// replace with the existing id to prevent accidental column deletion
					// since otherwise the imported field will be treated as a new one
					found := imported.Fields.GetByName(f.GetName())
					if found != nil && found.Type() == f.Type() {
						found.SetId(f.GetId())
					}
					imported.Fields.Add(f)
				}
			}
		} else {
			imported = &Collection{}

			rawData, err := json.Marshal(data)
			if err != nil {
				return nil, err
			}

			// load the imported data
			err = json.Unmarshal(rawData, imported)
			if err != nil {
				return nil, err
			}
		}

		imported.IntegrityChecks(false)

		importedCollections[i] = imported
		mappedImported[imported.Id] = imported
	}

	// reorder views last since the view query could depend on some of the other collections
	slices.SortStableFunc(importedCollections, func(a, b *Collection) int {
		cmpA := -1
		if a.IsView() {
			cmpA = 1
		}

		cmpB := -1
		if b.IsView() {
			cmpB = 1
		}

		res := cmp.Compare(cmpA, cmpB)
		if res == 0 {
			res = a.Created.Compare(b.Created)
			if res == 0 {
				res = a.Updated.Compare(b.Updated)
			}
		}
		return res
	})

	return importedCollections, nil
}

// executeCollectionsImport applies the prepared collections import in the
// context of txApp (usually within a transaction).
//
// If plan is non-nil, the applied changes are also recorded into it
// (in the same order they are applied) without altering the execution flow.
//
// This method is shared between the regular and the dry-run import to ensure
// that both use the same validations and dependency order.
func executeCollectionsImport(txApp App, importedCollections []*Collection, deleteMissing bool, plan *CollectionsImportPlan) error {
	existingCollections := []*Collection{}
	if err := txApp.CollectionQuery().OrderBy("updated ASC").All(&existingCollections); err != nil {
		return err
	}
	mappedExisting := make(map[string]*Collection, len(existingCollections))
	for _, existing := range existingCollections {
		existing.IntegrityChecks(false)
		mappedExisting[existing.Id] = existing
	}

	mappedImported := make(map[string]*Collection, len(importedCollections))
	for _, imported := range importedCollections {
		mappedImported[imported.Id] = imported
	}

	// delete old collections not available in the new configuration
	// (before saving the imports in case a deleted collection name is being reused)
	if deleteMissing {
		toDelete := []*Collection{}
		for _, existing := range existingCollections {
			if mappedImported[existing.Id] != nil || existing.System {
				continue // exist or system
			}
			toDelete = append(toDelete, existing)
		}

		if plan != nil {
			// build the delete plan items before the actual deletion so that
			// the records counts and relation references reflect the pre-import state
			for _, existing := range toDelete {
				item, err := buildCollectionsImportDeletePlanItem(txApp, existing)
				if err != nil {
					return err
				}
				plan.addItem(item)
			}
		}

		for _, existing := range toDelete {
			// delete collection
			if err := txApp.Delete(existing); err != nil {
				return err
			}
		}
	}

	// upsert imported collections
	for _, imported := range importedCollections {
		original := mappedExisting[imported.Id]

		var fieldValueCounts map[string]int64
		if plan != nil && original != nil {
			// count the non-empty values of the to-be-removed or retyped fields
			// before the save alters the underlying table
			var err error
			fieldValueCounts, err = countImportPlanFieldValues(txApp, imported, original)
			if err != nil {
				return err
			}
		}

		if err := txApp.SaveNoValidate(imported); err != nil {
			return fmt.Errorf("failed to save collection %q: %w", imported.Name, err)
		}

		if plan != nil {
			item, err := buildCollectionsImportUpsertPlanItem(imported, original, fieldValueCounts)
			if err != nil {
				return err
			}
			if item != nil { // could be nil for no-op updates
				plan.addItem(item)
			}
		}
	}

	// run validations
	for _, imported := range importedCollections {
		original := mappedExisting[imported.Id]
		if original == nil {
			original = imported
		}

		validator := newCollectionValidator(
			context.Background(),
			txApp,
			imported,
			original,
		)
		if err := validator.run(); err != nil {
			// serialize the validation error(s)
			serializedErr, _ := json.Marshal(
				err,
				jsontext.WithIndentPrefix(""),
				jsontext.WithIndent("  "),
			)

			return validation.Errors{"collections": validation.NewError(
				"validation_collections_import_failure",
				fmt.Sprintf("Data validations failed for collection %q (%s):\n%s", imported.Name, imported.Id, serializedErr),
			)}
		}
	}

	return nil
}

// addItem appends item to the plan and updates the plan totals.
func (plan *CollectionsImportPlan) addItem(item *CollectionsImportPlanItem) {
	plan.Items = append(plan.Items, item)

	switch item.Action {
	case CollectionsImportPlanActionCreate:
		plan.TotalCreates++
	case CollectionsImportPlanActionUpdate:
		plan.TotalUpdates++
	case CollectionsImportPlanActionDelete:
		plan.TotalDeletes++
	}

	plan.TotalRecordsAffected += item.RecordsCount
	for _, f := range item.RemovedFields {
		if f.DataLoss {
			plan.TotalRecordsAffected += f.AffectedRecords
		}
	}
	for _, f := range item.ChangedFields {
		if f.DataLoss {
			plan.TotalRecordsAffected += f.AffectedRecords
		}
	}
}

// buildCollectionsImportDeletePlanItem builds a plan item for the deletion
// of the specified existing collection, including the number of records
// that would be deleted and the current inbound relation references.
func buildCollectionsImportDeletePlanItem(txApp App, existing *Collection) (*CollectionsImportPlanItem, error) {
	item := &CollectionsImportPlanItem{
		Id:     existing.Id,
		Name:   existing.Name,
		Type:   existing.Type,
		System: existing.System,
		Action: CollectionsImportPlanActionDelete,
	}

	if !existing.IsView() {
		count, err := txApp.CountRecords(existing)
		if err != nil {
			return nil, fmt.Errorf("failed to count the records of the to-be-deleted collection %q: %w", existing.Name, err)
		}
		item.RecordsCount = count
	}

	references, err := txApp.FindCollectionReferences(existing, existing.Id)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch the references of the to-be-deleted collection %q: %w", existing.Name, err)
	}
	for refCollection, fields := range references {
		for _, f := range fields {
			item.ReferencedBy = append(item.ReferencedBy, refCollection.Name+"."+f.GetName())
		}
	}
	slices.Sort(item.ReferencedBy)

	return item, nil
}

// buildCollectionsImportUpsertPlanItem builds a create or update plan item
// by comparing the imported collection state with its original (if any).
//
// It must be called after the imported collection was saved so that the
// saved model reflects the final normalized fields state.
//
// Returns nil if the imported collection is not actually changed
// (aka. a no-op update).
//
// fieldValueCounts should contain the precomputed non-empty values counts
// for the removed or retyped fields (see [countImportPlanFieldValues]).
func buildCollectionsImportUpsertPlanItem(imported *Collection, original *Collection, fieldValueCounts map[string]int64) (*CollectionsImportPlanItem, error) {
	item := &CollectionsImportPlanItem{
		Id:     imported.Id,
		Name:   imported.Name,
		Type:   imported.Type,
		System: imported.System,
	}

	// create
	if original == nil {
		item.Action = CollectionsImportPlanActionCreate
		for _, f := range imported.Fields {
			item.AddedFields = append(item.AddedFields, &CollectionsImportPlanFieldChange{
				Id:   f.GetId(),
				Name: f.GetName(),
				Type: f.Type(),
			})
		}
		return item, nil
	}

	// update
	item.Action = CollectionsImportPlanActionUpdate

	if original.IsView() {
		// view fields are autogenerated from the view query on each save
		// and their ids are not stable, so loosely compare them by name and type
		originalFieldTypes := map[string]string{}
		for _, f := range original.Fields {
			originalFieldTypes[f.GetName()] = f.Type()
		}
		importedFieldTypes := map[string]string{}
		for _, f := range imported.Fields {
			importedFieldTypes[f.GetName()] = f.Type()

			originalType, ok := originalFieldTypes[f.GetName()]
			if !ok {
				item.AddedFields = append(item.AddedFields, &CollectionsImportPlanFieldChange{
					Id:   f.GetId(),
					Name: f.GetName(),
					Type: f.Type(),
				})
			} else if originalType != f.Type() {
				item.ChangedFields = append(item.ChangedFields, &CollectionsImportPlanFieldChange{
					Id:           f.GetId(),
					Name:         f.GetName(),
					Type:         f.Type(),
					PreviousType: originalType,
				})
			}
		}
		for _, f := range original.Fields {
			if _, ok := importedFieldTypes[f.GetName()]; !ok {
				item.RemovedFields = append(item.RemovedFields, &CollectionsImportPlanFieldChange{
					Id:   f.GetId(),
					Name: f.GetName(),
					Type: f.Type(),
				})
			}
		}
	} else {
		for _, f := range imported.Fields {
			originalField := original.Fields.GetById(f.GetId())
			if originalField == nil {
				item.AddedFields = append(item.AddedFields, &CollectionsImportPlanFieldChange{
					Id:   f.GetId(),
					Name: f.GetName(),
					Type: f.Type(),
				})
				continue
			}

			equal, err := importPlanFieldsEqual(originalField, f)
			if err != nil {
				return nil, err
			}
			if !equal {
				change := &CollectionsImportPlanFieldChange{
					Id:           f.GetId(),
					Name:         f.GetName(),
					Type:         f.Type(),
					PreviousType: originalField.Type(),
				}
				// a field type change recreates the underlying column discarding its data
				if f.Type() != originalField.Type() {
					change.DataLoss = true
					change.AffectedRecords = fieldValueCounts[originalField.GetId()]
				}
				item.ChangedFields = append(item.ChangedFields, change)
			}
		}

		for _, originalField := range original.Fields {
			if imported.Fields.GetById(originalField.GetId()) != nil {
				continue
			}

			item.RemovedFields = append(item.RemovedFields, &CollectionsImportPlanFieldChange{
				Id:              originalField.GetId(),
				Name:            originalField.GetName(),
				Type:            originalField.Type(),
				DataLoss:        true, // the column and its data will be dropped
				AffectedRecords: fieldValueCounts[originalField.GetId()],
			})
		}
	}

	// skip no-op updates (the fields diff is empty and the rest of the
	// serialized collection state, excluding the timestamps, is the same)
	if len(item.AddedFields) == 0 && len(item.RemovedFields) == 0 && len(item.ChangedFields) == 0 {
		equal, err := importPlanCollectionsEqual(imported, original)
		if err != nil {
			return nil, err
		}
		if equal {
			return nil, nil
		}
	}

	return item, nil
}

// importPlanCollectionsEqual compares the deterministic serialized state of
// 2 collections excluding their timestamps and fields (the fields changes
// are tracked separately by the plan item fields diffs).
func importPlanCollectionsEqual(a, b *Collection) (bool, error) {
	stripTimestamps := func(c *Collection) ([]byte, error) {
		raw, err := json.Marshal(c, json.Deterministic(true))
		if err != nil {
			return nil, err
		}

		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			return nil, err
		}
		delete(m, "created")
		delete(m, "updated")
		delete(m, "fields")

		return json.Marshal(m, json.Deterministic(true))
	}

	rawA, err := stripTimestamps(a)
	if err != nil {
		return false, err
	}

	rawB, err := stripTimestamps(b)
	if err != nil {
		return false, err
	}

	return bytes.Equal(rawA, rawB), nil
}

// countImportPlanFieldValues returns the number of existing records with
// a non-empty value for each of the to-be-removed or retyped fields
// (map of field id to records count).
//
// It must be called before the imported collection is saved because
// the save could drop or alter the underlying table columns.
func countImportPlanFieldValues(txApp App, imported *Collection, original *Collection) (map[string]int64, error) {
	if original.IsView() {
		return nil, nil // views don't own records data
	}

	counts := map[string]int64{}

	// removed fields
	for _, originalField := range original.Fields {
		if imported.Fields.GetById(originalField.GetId()) != nil {
			continue
		}

		count, err := countNonEmptyImportPlanFieldValues(txApp, original, originalField.GetName())
		if err != nil {
			return nil, err
		}
		counts[originalField.GetId()] = count
	}

	// retyped fields
	for _, f := range imported.Fields {
		originalField := original.Fields.GetById(f.GetId())
		if originalField == nil || originalField.Type() == f.Type() {
			continue
		}

		count, err := countNonEmptyImportPlanFieldValues(txApp, original, originalField.GetName())
		if err != nil {
			return nil, err
		}
		counts[originalField.GetId()] = count
	}

	return counts, nil
}

// importPlanFieldsEqual compares the deterministic serialized state of 2 fields.
func importPlanFieldsEqual(a, b Field) (bool, error) {
	rawA, err := json.Marshal(a, json.Deterministic(true))
	if err != nil {
		return false, err
	}

	rawB, err := json.Marshal(b, json.Deterministic(true))
	if err != nil {
		return false, err
	}

	return bytes.Equal(rawA, rawB), nil
}

// countNonEmptyImportPlanFieldValues returns the number of existing records
// in the collection that have a non-empty value for the specified field.
func countNonEmptyImportPlanFieldValues(txApp App, collection *Collection, fieldName string) (int64, error) {
	if collection.IsView() {
		return 0, nil // views don't own records data
	}

	var total int64
	// note: the field name is safe to interpolate because it is already
	// validated to match a regular column identifier ([a-zA-Z0-9_] chars)
	err := txApp.RecordQuery(collection).
		Select("count(*)").
		AndWhere(dbx.NewExp(fmt.Sprintf(
			"`%[1]s` IS NOT NULL AND `%[1]s` != ''", fieldName,
		))).
		Row(&total)
	if err != nil {
		return 0, fmt.Errorf("failed to count the non-empty values of %q in collection %q: %w", fieldName, collection.Name, err)
	}

	return total, nil
}
