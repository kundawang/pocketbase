package apis

import (
	"io"
	"net/http"

	validation "github.com/pocketbase/ozzo-validation/v4"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/core/validators"
	"github.com/pocketbase/pocketbase/tools/archive"
	"github.com/pocketbase/pocketbase/tools/filesystem"
)

func backupUpload(e *core.RequestEvent) error {
	fsys, err := e.App.NewBackupsFilesystem()
	if err != nil {
		return err
	}
	defer fsys.Close()

	form := new(backupUploadForm)
	form.fsys = fsys
	files, _ := e.FindUploadedFiles("file")
	if len(files) > 0 {
		form.File = files[0]
	}

	err = form.validate()
	if err != nil {
		return e.BadRequestError("An error occurred while validating the submitted data.", err)
	}

	err = fsys.UploadFile(form.File, form.File.OriginalName)
	if err != nil {
		return e.BadRequestError("Failed to upload backup.", err)
	}

	// we don't retrieve the generated backup file because it may not be
	// available yet due to the eventually consistent nature of some S3 providers
	return e.NoContent(http.StatusNoContent)
}

// -------------------------------------------------------------------

type backupUploadForm struct {
	fsys *filesystem.System

	File *filesystem.File `json:"file"`
}

func (form *backupUploadForm) validate() error {
	return validation.ValidateStruct(form,
		validation.Field(
			&form.File,
			validation.Required,
			validation.By(validators.UploadedFileMimeType([]string{"application/zip"})),
			validation.By(form.checkBackupArchive),
			validation.By(form.checkUniqueName),
		),
	)
}

// checkBackupArchive streams the uploaded zip and validates that it is a
// well-formed PocketBase backup in the format expected by RestoreBackup
// (required data.db entry, safe paths, bounded entries and decompressed
// size). The check runs before anything is persisted in the backups
// filesystem, so a rejected upload can neither appear in the backups list
// nor overwrite an existing backup object.
func (form *backupUploadForm) checkBackupArchive(value any) error {
	v, _ := value.(*filesystem.File)
	if v == nil {
		return nil // nothing to check (the Required rule reports the missing file)
	}

	rc, err := v.Reader.Open()
	if err != nil {
		return validation.NewError(
			"validation_backup_archive_invalid",
			"Failed to read the uploaded backup archive.",
		)
	}
	defer func() { _ = rc.Close() }()

	ra, ok := rc.(io.ReaderAt)
	if !ok {
		return validation.NewError(
			"validation_backup_archive_invalid",
			"Failed to validate the uploaded backup archive (unsupported reader).",
		)
	}

	_, err = archive.ValidateBackup(ra, v.Size, archive.DefaultBackupValidationOptions())
	if err != nil {
		return validation.NewError(
			"validation_backup_archive_invalid",
			"The uploaded file is not a valid PocketBase backup: "+err.Error(),
		)
	}

	return nil
}

func (form *backupUploadForm) checkUniqueName(value any) error {
	v, _ := value.(*filesystem.File)
	if v == nil {
		return nil // nothing to check
	}

	// note: we use the original name because that is what we upload
	if exists, err := form.fsys.Exists(v.OriginalName); err != nil || exists {
		return validation.NewError("validation_backup_name_exists", "Backup file with the specified name already exists.")
	}

	return nil
}
