package apis

import (
	"time"

	validation "github.com/pocketbase/ozzo-validation/v4"
	"github.com/pocketbase/pocketbase/core"
)

// maxImpersonateDuration is the maximum allowed custom impersonate token duration
// (in seconds).
//
// It matches the max auth token duration from the collection settings (see TokenConfig)
// and, more importantly, it is well within [time.Duration]'s max representable value
// (time.Duration(math.MaxInt64) is ~292y while ~3y is the intended upper limit for
// an impersonate token).
const maxImpersonateDuration int64 = 94670856 // ~3y

// note: for now allow superusers but it may change in the future to allow access
// also to users with "Manage API" rule access depending on the use cases that will arise
func recordAuthImpersonate(e *core.RequestEvent) error {
	if !e.HasSuperuserAuth() {
		return e.ForbiddenError("", nil)
	}

	collection, err := findAuthCollection(e)
	if err != nil {
		return err
	}

	record, err := e.App.FindRecordById(collection, e.Request.PathValue("id"))
	if err != nil {
		return e.NotFoundError("", err)
	}

	form := &impersonateForm{}
	if err = e.BindBody(form); err != nil {
		return e.BadRequestError("An error occurred while loading the submitted data.", err)
	}
	if err = form.validate(); err != nil {
		return e.BadRequestError("An error occurred while validating the submitted data.", err)
	}

	// note: form.Duration is validated to be within [0, maxImpersonateDuration]
	// before the conversion to avoid seconds -> time.Duration overflow that
	// previously could silently fallback to the collection default duration
	token, expiresAt, err := record.NewStaticAuthTokenWithExpiration(time.Duration(form.Duration) * time.Second)
	if err != nil {
		return e.InternalServerError("Failed to generate static auth token", err)
	}

	return recordAuthResponseWithExpiration(e, record, token, "", nil, expiresAt)
}

// -------------------------------------------------------------------

type impersonateForm struct {
	// Duration is the optional custom token duration in seconds.
	Duration int64 `form:"duration" json:"duration"`
}

func (form *impersonateForm) validate() error {
	return validation.ValidateStruct(form,
		// note: duration=0 means "fallback to the collection auth token duration"
		validation.Field(&form.Duration,
			validation.Min(int64(0)),
			validation.Max(maxImpersonateDuration),
		),
	)
}
