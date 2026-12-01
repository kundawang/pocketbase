package apis

import (
	"database/sql"
	"errors"
	"fmt"
	"net/http"

	validation "github.com/pocketbase/ozzo-validation/v4"
	"github.com/pocketbase/ozzo-validation/v4/is"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/mails"
	"github.com/pocketbase/pocketbase/tools/routine"
	"github.com/pocketbase/pocketbase/tools/security"
)

func recordRequestOTP(e *core.RequestEvent) error {
	collection, err := findAuthCollection(e)
	if err != nil {
		return err
	}

	if !collection.OTP.Enabled {
		return e.ForbiddenError("The collection is not configured to allow OTP authentication.", nil)
	}

	form := &createOTPForm{}
	if err = e.BindBody(form); err != nil {
		return firstApiError(err, e.BadRequestError("An error occurred while loading the submitted data.", err))
	}
	if err = form.validate(); err != nil {
		return firstApiError(err, e.BadRequestError("An error occurred while validating the submitted data.", err))
	}

	record, err := e.App.FindAuthRecordByEmail(collection, form.Email)

	// ignore not found errors to allow custom record find implementations
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return e.InternalServerError("", err)
	}

	event := new(core.RecordCreateOTPRequestEvent)
	event.RequestEvent = e
	event.Password = security.RandomStringWithAlphabet(collection.OTP.Length, "1234567890")
	event.Collection = collection
	event.Record = record

	originalApp := e.App

	return e.App.OnRecordRequestOTPRequest().Trigger(event, func(e *core.RecordCreateOTPRequestEvent) error {
		if e.Record == nil {
			// write a dummy 200 response as a very rudimentary emails enumeration "protection"
			e.JSON(http.StatusOK, map[string]string{
				"otpId": core.GenerateDefaultRandomId(),
			})

			return fmt.Errorf("missing or invalid %s OTP auth record with email %s", collection.Name, form.Email)
		}

		// Atomically decide the outcome for this account: enforce the OTP
		// capacity by reusing the newest recent OTP once the quota is reached,
		// or create and persist a new OTP. The per-account lock together with
		// the transactional check prevents concurrent requests for the same
		// account from both seeing the quota as available and signing out
		// multiple codes and emails.
		// ---
		otp, created, err := core.ResolveOTPForRecord(
			e.App,
			e.Record,
			e.Password,
			collection.OTP.DurationTime(),
			!e.App.IsDev(),
		)
		if err != nil {
			return firstApiError(err, e.InternalServerError("Failed to resolve the OTP request.", err))
		}

		otpId := otp.Id

		if created {
			// send OTP email in the background as a very basic timing attacks
			// and emails enumeration protection (the HTTP response must not
			// wait for the mail delivery)
			// ---
			password := e.Password
			authRecord := e.Record
			app := originalApp

			routine.FireAndForget(func() {
				sendErr := mails.SendRecordOTP(app, authRecord, otpId, password)
				if sendErr == nil {
					return
				}

				app.Logger().Error("Failed to send OTP email", "error", sendErr, "otpId", otpId)

				// Remove the OTP so that a code that was never delivered
				// cannot remain linked to the account and be reused by a
				// later over-quota request. The deletion is serialized with
				// the same per-account decision lock.
				if delErr := core.DeleteUndeliveredOTP(app, otp); delErr != nil {
					app.Logger().Error(
						"Failed to delete the undelivered OTP",
						"error", errors.Join(sendErr, delErr),
						"otpId", otpId,
					)
				}
			})
		}

		return execAfterSuccessTx(true, e.App, func() error {
			return e.JSON(http.StatusOK, map[string]string{"otpId": otpId})
		})
	})
}

// -------------------------------------------------------------------

type createOTPForm struct {
	Email string `form:"email" json:"email"`
}

func (form createOTPForm) validate() error {
	return validation.ValidateStruct(&form,
		validation.Field(&form.Email, validation.Required, validation.Length(1, 255), is.EmailFormat),
	)
}
