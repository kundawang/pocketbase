package core

import (
	"database/sql"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/tools/types"
)

const (
	// DefaultLogsCleanupBatchSize is the default maximum number of logs
	// that a single batched cleanup step may delete.
	DefaultLogsCleanupBatchSize int = 1000

	// MaxLogsCleanupBatchSize is the hard upper bound for a cleanup batch.
	//
	// It keeps a single delete/select round-trip small even when the caller
	// provides an explicit batchSize.
	MaxLogsCleanupBatchSize int = 10000
)

// LogsPreview is the dry-run summary of a filtered logs cleanup.
type LogsPreview struct {
	// Count is the number of logs matching the preview filter.
	Count int `json:"count"`

	// Earliest is the created time of the oldest matching log.
	//
	// It is nil when the filter matches no logs.
	Earliest *types.DateTime `json:"earliest"`

	// Latest is the created time of the newest matching log.
	//
	// It is nil when the filter matches no logs.
	Latest *types.DateTime `json:"latest"`

	// BatchSize is the effective per-batch delete limit that will be used
	// when the cleanup is confirmed.
	BatchSize int `json:"batchSize"`
}

// LogsCleanupResult describes the outcome of a filtered logs cleanup.
type LogsCleanupResult struct {
	// Deleted is the total number of deleted log rows.
	Deleted int `json:"deleted"`

	// Batches is the number of bounded delete batches that were executed.
	Batches int `json:"batches"`

	// BatchSize is the effective per-batch limit used by the cleanup.
	BatchSize int `json:"batchSize"`
}

// NormalizeLogsCleanupBatchSize clamps the requested batch size into the
// supported range. Non-positive values fall back to the default and
// values above the maximum are clamped to [MaxLogsCleanupBatchSize].
func NormalizeLogsCleanupBatchSize(size int) int {
	if size <= 0 {
		return DefaultLogsCleanupBatchSize
	}
	if size > MaxLogsCleanupBatchSize {
		return MaxLogsCleanupBatchSize
	}
	return size
}

// LogsPreview returns the number of logs matching expr together with the
// earliest and latest created timestamps of the matching rows.
//
// The aggregate is executed as a single SQL statement so the count and the
// time bounds always describe the same database state. The method is
// read-only and never modifies the logs.
//
// A nil expr matches all logs.
func (app *BaseApp) LogsPreview(expr dbx.Expression, batchSize int) (*LogsPreview, error) {
	batchSize = NormalizeLogsCleanupBatchSize(batchSize)

	var count int
	var earliest, latest sql.NullString

	query := app.LogQuery().
		Select("COUNT([[id]]) AS count", "MIN([[created]]) AS earliest", "MAX([[created]]) AS latest")

	if expr != nil {
		query.AndWhere(expr)
	}

	// the aggregate query always returns exactly one row
	if err := query.Row(&count, &earliest, &latest); err != nil {
		return nil, err
	}

	preview := &LogsPreview{
		Count:     count,
		BatchSize: batchSize,
	}

	if earliest.Valid && earliest.String != "" {
		if d, err := types.ParseDateTime(earliest.String); err == nil {
			preview.Earliest = &d
		}
	}

	if latest.Valid && latest.String != "" {
		if d, err := types.ParseDateTime(latest.String); err == nil {
			preview.Latest = &d
		}
	}

	return preview, nil
}

// DeleteLogs deletes the logs matching expr in bounded primary-key batches
// and returns the total number of deleted rows and executed batches.
//
// For every batch a bounded set of matching ids is selected (ordered by id
// for deterministic progress) and the rows are then deleted by their
// primary keys, so each individual delete statement affects at most
// batchSize rows. The same compiled filter expression is re-evaluated for
// each batch, which keeps the deletion aligned with the filter used for the
// preview. Concurrent writers that insert rows not matching the filter
// (e.g. newer logs outside of a cleaned time window) are never selected and
// therefore never deleted; matching rows inserted concurrently are picked
// up by the subsequent batches.
//
// The deletion is executed as plain SQL (no model hook events are fired),
// matching the behavior of [BaseApp.DeleteOldLogs] and the legacy logs
// truncate endpoint.
//
// A nil expr deletes all logs in batches.
func (app *BaseApp) DeleteLogs(expr dbx.Expression, batchSize int) (*LogsCleanupResult, error) {
	batchSize = NormalizeLogsCleanupBatchSize(batchSize)

	result := &LogsCleanupResult{BatchSize: batchSize}

	for {
		var ids []string

		selectQuery := app.LogQuery().
			Select("[[id]]").
			OrderBy("[[id]] ASC").
			Limit(int64(batchSize))

		if expr != nil {
			selectQuery.AndWhere(expr)
		}

		if err := selectQuery.Column(&ids); err != nil {
			return result, err
		}

		if len(ids) == 0 {
			break
		}

		idValues := make([]any, len(ids))
		for i, id := range ids {
			idValues[i] = id
		}

		deleteQuery := app.AuxNonconcurrentDB().
			Delete(LogsTableName, dbx.HashExp{"id": idValues}).
			WithExecHook(execLockRetry(app.config.QueryTimeout, defaultMaxLockRetries))

		res, err := deleteQuery.Execute()
		if err != nil {
			return result, err
		}

		affected, err := res.RowsAffected()
		if err != nil {
			return result, err
		}

		result.Deleted += int(affected)
		result.Batches++
	}

	return result, nil
}
