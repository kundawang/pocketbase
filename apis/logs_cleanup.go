package apis

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tools/search"
)

// logsCleanupBatchSizeParam is the query/body parameter used to override
// the maximum number of logs deleted per cleanup batch.
const logsCleanupBatchSizeParam = "batchSize"

// logsCleanupForm is the optional JSON/form payload for the explicit
// selective cleanup confirmation endpoint (POST /api/logs/clean).
type logsCleanupForm struct {
	// Filter is the same filter expression accepted by GET /api/logs.
	Filter string `form:"filter" json:"filter"`

	// BatchSize optionally overrides the default per-batch delete limit.
	BatchSize int `form:"batchSize" json:"batchSize"`

	// DryRun returns the preview summary instead of deleting anything.
	DryRun bool `form:"dryRun" json:"dryRun"`
}

// resolveLogsFilter parses and validates a logs filter expression using the
// exact same allowed fields and grammar as the logs list endpoint
// (GET /api/logs).
//
// An empty or whitespace-only filter yields a nil expression (matches all
// logs) without an error. A syntactically invalid filter or one referencing
// a disallowed field returns an error and the caller must not perform any
// deletion.
func resolveLogsFilter(rawFilter string) (dbx.Expression, error) {
	filter := strings.TrimSpace(rawFilter)
	if filter == "" {
		return nil, nil
	}

	if len(filter) > search.MaxFilterLength {
		return nil, search.ErrFilterLengthLimit
	}

	return search.FilterData(filter).BuildExpr(
		search.NewSimpleFieldResolver(logFilterFields...),
	)
}

// logsBatchSize resolves the effective batch size from the request query
// string and an optional bound form body. A zero/absent value is returned
// and the core layer applies its default and clamping rules.
func logsBatchSize(e *core.RequestEvent, form *logsCleanupForm) int {
	if raw := strings.TrimSpace(e.Request.URL.Query().Get(logsCleanupBatchSizeParam)); raw != "" {
		if value, err := strconv.Atoi(raw); err == nil {
			return value
		}
	}

	if form != nil && form.BatchSize > 0 {
		return form.BatchSize
	}

	return 0
}

// logsDryRun reports whether the request asks for a preview-only run.
func logsDryRun(e *core.RequestEvent, form *logsCleanupForm) bool {
	if raw := strings.TrimSpace(e.Request.URL.Query().Get("dryRun")); raw != "" {
		if value, err := strconv.ParseBool(raw); err == nil {
			return value
		}
	}

	return form != nil && form.DryRun
}

// logsPreview handles GET /api/logs/preview (and the
// GET /api/logs/clean/preview and GET /api/logs/cleanup/preview aliases).
//
// It reuses the list endpoint filter syntax to compute the matching count
// and the earliest/latest created times without modifying any logs.
func logsPreview(e *core.RequestEvent) error {
	expr, err := resolveLogsFilter(e.Request.URL.Query().Get(search.FilterQueryParam))
	if err != nil {
		return e.BadRequestError("Invalid filter format.", err)
	}

	preview, err := e.App.LogsPreview(expr, logsBatchSize(e, nil))
	if err != nil {
		return e.InternalServerError("Failed to generate logs preview.", err)
	}

	return e.JSON(http.StatusOK, preview)
}

// logsPreviewPost handles POST /api/logs/preview for clients that prefer to
// send the filter (and batch size) as a JSON/form body. It is read-only.
func logsPreviewPost(e *core.RequestEvent) error {
	form := &logsCleanupForm{}
	if err := e.BindBody(form); err != nil {
		return e.BadRequestError("Invalid request body.", err)
	}

	filterRaw := e.Request.URL.Query().Get(search.FilterQueryParam)
	if strings.TrimSpace(filterRaw) == "" {
		filterRaw = form.Filter
	}

	expr, err := resolveLogsFilter(filterRaw)
	if err != nil {
		return e.BadRequestError("Invalid filter format.", err)
	}

	preview, err := e.App.LogsPreview(expr, logsBatchSize(e, form))
	if err != nil {
		return e.InternalServerError("Failed to generate logs preview.", err)
	}

	return e.JSON(http.StatusOK, preview)
}

// logsCleanupConfirm handles POST /api/logs/clean (and the
// POST /api/logs/cleanup alias).
//
// It is the explicit confirmation step of the preview -> selective cleanup
// flow: the caller first previews the same filter via GET /api/logs/preview
// and then invokes this endpoint with the identical filter. The matching
// logs are deleted in bounded batches. An invalid filter is rejected with
// 400 before any deletion happens.
//
// The explicit action requires a non-empty filter; the legacy full truncate
// remains available unchanged through DELETE /api/logs without a filter.
func logsCleanupConfirm(e *core.RequestEvent) error {
	form := &logsCleanupForm{}
	if err := e.BindBody(form); err != nil {
		return e.BadRequestError("Invalid request body.", err)
	}

	filterRaw := e.Request.URL.Query().Get(search.FilterQueryParam)
	if strings.TrimSpace(filterRaw) == "" {
		filterRaw = form.Filter
	}

	if strings.TrimSpace(filterRaw) == "" {
		return e.BadRequestError(
			"A non-empty filter is required for selective log cleanup. Use DELETE /api/logs without a filter to truncate all logs.",
			nil,
		)
	}

	expr, err := resolveLogsFilter(filterRaw)
	if err != nil {
		return e.BadRequestError("Invalid filter format.", err)
	}

	batchSize := logsBatchSize(e, form)

	if logsDryRun(e, form) {
		preview, err := e.App.LogsPreview(expr, batchSize)
		if err != nil {
			return e.InternalServerError("Failed to generate logs preview.", err)
		}

		return e.JSON(http.StatusOK, preview)
	}

	result, err := e.App.DeleteLogs(expr, batchSize)
	if err != nil {
		return e.InternalServerError("Failed to delete logs matching the filter.", err)
	}

	return e.JSON(http.StatusOK, result)
}
