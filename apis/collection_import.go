package apis

import (
	"errors"
	"net/http"

	validation "github.com/pocketbase/ozzo-validation/v4"
	"github.com/pocketbase/pocketbase/core"
)

func collectionsImport(e *core.RequestEvent) error {
	form := new(collectionsImportForm)

	err := e.BindBody(form)
	if err != nil {
		return firstApiError(err, e.BadRequestError("An error occurred while loading the submitted data.", err))
	}

	err = form.validate()
	if err != nil {
		return firstApiError(err, e.BadRequestError("An error occurred while validating the submitted data.", err))
	}

	event := new(core.CollectionsImportRequestEvent)
	event.RequestEvent = e
	event.CollectionsData = form.Collections
	event.DeleteMissing = form.DeleteMissing
	event.DryRun = form.DryRun
	event.ExpectedSchemaVersion = form.ExpectedSchemaVersion

	return event.App.OnCollectionsImportRequest().Trigger(event, func(e *core.CollectionsImportRequestEvent) error {
		// dry-run - only generate a preview plan without persisting any changes
		if e.DryRun {
			plan, planErr := e.App.PlanCollectionsImport(e.CollectionsData, e.DeleteMissing)
			if planErr == nil {
				return e.JSON(http.StatusOK, plan)
			}

			return collectionsImportError(e.RequestEvent, planErr)
		}

		importErr := e.App.ImportCollectionsWithOptions(e.CollectionsData, core.ImportCollectionsOptions{
			DeleteMissing:         e.DeleteMissing,
			ExpectedSchemaVersion: e.ExpectedSchemaVersion,
		})
		if importErr == nil {
			return execAfterSuccessTx(true, e.App, func() error {
				return e.NoContent(http.StatusNoContent)
			})
		}

		// stale plan (the collections schema was changed after the plan was generated)
		if errors.Is(importErr, core.ErrStaleCollectionsImportPlan) {
			return NewApiError(http.StatusConflict, "Failed to import collections.", validation.Errors{"collections": validation.NewError(
				"validation_stale_collections_import_plan",
				"The submitted import plan is stale because the collections schema has changed after the plan was generated. Please regenerate the plan and try again.",
			)})
		}

		return collectionsImportError(e.RequestEvent, importErr)
	})
}

func collectionsImportError(e *core.RequestEvent, err error) error {
	// validation failure
	var validationErrors validation.Errors
	if errors.As(err, &validationErrors) {
		return e.BadRequestError("Failed to import collections.", validationErrors)
	}

	// generic/db failure
	return e.BadRequestError("Failed to import collections.", validation.Errors{"collections": validation.NewError(
		"validation_collections_import_failure",
		"Failed to import the collections configuration. Raw error:\n"+err.Error(),
	)})
}

// -------------------------------------------------------------------

type collectionsImportForm struct {
	Collections           []map[string]any `form:"collections" json:"collections"`
	DeleteMissing         bool             `form:"deleteMissing" json:"deleteMissing"`
	DryRun                bool             `form:"dryRun" json:"dryRun"`
	ExpectedSchemaVersion string           `form:"expectedSchemaVersion" json:"expectedSchemaVersion"`
}

func (form *collectionsImportForm) validate() error {
	return validation.ValidateStruct(form,
		validation.Field(&form.Collections, validation.Required),
	)
}
