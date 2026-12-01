package core

import (
	"errors"
	"sync"
	"time"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/tools/types"
)

// otpAccountLocksStoreKey is the app.Store key holding the per-account OTP
// decision lock registry.
const otpAccountLocksStoreKey = "__pbOTPAccountLocks__"

// otpRecentReuseThreshold preserves the historical OTP quota policy: the reuse
// branch is reached once the running count of non-expired OTPs exceeds 9,
// i.e. when the account already has 10 recent OTPs.
const otpRecentReuseThreshold = 9

// otpAccountLockRegistry keeps one mutex per auth account (identified by the
// OTP collectionRef + recordRef pair). It serializes the capacity check, the
// reuse/create decision and the compensating deletion of undelivered OTPs.
type otpAccountLockRegistry struct {
	mu    sync.Mutex
	locks map[string]*sync.Mutex
}

// Lock acquires and returns the unlock function for the mutex associated
// with the provided account key.
func (r *otpAccountLockRegistry) Lock(key string) func() {
	r.mu.Lock()
	l, ok := r.locks[key]
	if !ok {
		l = &sync.Mutex{}
		r.locks[key] = l
	}
	r.mu.Unlock()

	l.Lock()

	return l.Unlock
}

func otpAccountLockKey(collectionRef, recordRef string) string {
	return collectionRef + "\x00" + recordRef
}

// lockOTPAccount serializes OTP decision-related critical sections for the
// specified auth account.
func lockOTPAccount(app App, collectionRef, recordRef string) func() {
	registry, _ := app.Store().GetOrSet(otpAccountLocksStoreKey, func() any {
		return &otpAccountLockRegistry{locks: map[string]*sync.Mutex{}}
	}).(*otpAccountLockRegistry)

	return registry.Lock(otpAccountLockKey(collectionRef, recordRef))
}

// ResolveOTPForRecord atomically performs the per-account OTP capacity decision
// for the provided auth record.
//
// When enforceLimit is true and the record already has reached the recent OTP
// quota (10 non-expired OTPs), the newest existing OTP is selected for reuse
// and no new OTP row is created. Otherwise a new OTP with the provided
// plaintext password is created and persisted.
//
// The capacity check, the reuse selection and the new OTP insert run as a
// single serialized (per account) transactional decision, so concurrent
// requests for the same account can no longer all observe the quota as
// available and sign out multiple codes and emails.
//
// The returned created flag reports whether the resolved OTP was newly
// created (in which case the caller is responsible for delivering its code and
// for removing it if delivery fails).
func ResolveOTPForRecord(app App, record *Record, password string, duration time.Duration, enforceLimit bool) (*OTP, bool, error) {
	unlock := lockOTPAccount(app, record.Collection().Id, record.Id)
	defer unlock()

	var resolved *OTP
	created := false

	err := app.RunInTransaction(func(txApp App) error {
		otps, err := txApp.FindAllOTPsByRecord(record)
		if err != nil {
			return err
		}

		if enforceLimit {
			// Keep the exact historical scan semantics: totalRecent is
			// incremented only for non-expired OTPs while the threshold
			// check is evaluated for every row in created DESC order.
			totalRecent := 0
			for _, existingOTP := range otps {
				if !existingOTP.HasExpired(duration) {
					totalRecent++
				}

				if totalRecent > otpRecentReuseThreshold {
					// otps are DESC sorted, so otps[0] is the last issued one
					resolved = otps[0]
					txApp.Logger().Warn(
						"Too many OTP requests - reusing the last issued",
						"recordId", record.Id,
						"collectionRef", record.Collection().Id,
						"otpId", resolved.Id,
					)
					return nil
				}
			}
		}

		otp := NewOTP(txApp)
		otp.SetCollectionRef(record.Collection().Id)
		otp.SetRecordRef(record.Id)
		otp.SetPassword(password)

		if err := txApp.Save(otp); err != nil {
			return err
		}

		resolved = otp
		created = true

		return nil
	})
	if err != nil {
		return nil, false, err
	}

	return resolved, created, nil
}

// DeleteUndeliveredOTP removes an OTP whose email delivery failed.
//
// The deletion is serialized with the per-account OTP decision so that an
// undelivered code cannot be selected by a concurrent reuse decision while
// its cleanup is in progress.
func DeleteUndeliveredOTP(app App, otp *OTP) error {
	unlock := lockOTPAccount(app, otp.CollectionRef(), otp.RecordRef())
	defer unlock()

	return app.Delete(otp)
}

// FindAllOTPsByRecord returns all OTP models linked to the provided auth record.
func (app *BaseApp) FindAllOTPsByRecord(authRecord *Record) ([]*OTP, error) {
	result := []*OTP{}

	err := app.RecordQuery(CollectionNameOTPs).
		AndWhere(dbx.HashExp{
			"collectionRef": authRecord.Collection().Id,
			"recordRef":     authRecord.Id,
		}).
		// id DESC is only a deterministic tiebreaker for OTPs sharing the
		// same created timestamp (e.g. fast concurrent inserts).
		OrderBy("created DESC", "id DESC").
		All(&result)

	if err != nil {
		return nil, err
	}

	return result, nil
}

// FindAllOTPsByCollection returns all OTP models linked to the provided collection.
func (app *BaseApp) FindAllOTPsByCollection(collection *Collection) ([]*OTP, error) {
	result := []*OTP{}

	err := app.RecordQuery(CollectionNameOTPs).
		AndWhere(dbx.HashExp{"collectionRef": collection.Id}).
		OrderBy("created DESC").
		All(&result)

	if err != nil {
		return nil, err
	}

	return result, nil
}

// FindOTPById returns a single OTP model by its id.
func (app *BaseApp) FindOTPById(id string) (*OTP, error) {
	result := &OTP{}

	err := app.RecordQuery(CollectionNameOTPs).
		AndWhere(dbx.HashExp{"id": id}).
		Limit(1).
		One(result)

	if err != nil {
		return nil, err
	}

	return result, nil
}

// DeleteAllOTPsByRecord deletes all OTP models associated with the provided record.
//
// Returns a combined error with the failed deletes.
func (app *BaseApp) DeleteAllOTPsByRecord(authRecord *Record) error {
	models, err := app.FindAllOTPsByRecord(authRecord)
	if err != nil {
		return err
	}

	var errs []error
	for _, m := range models {
		if err := app.Delete(m); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}

	return nil
}

// DeleteExpiredOTPs deletes the expired OTPs for all auth collections.
func (app *BaseApp) DeleteExpiredOTPs() error {
	authCollections, err := app.FindAllCollections(CollectionTypeAuth)
	if err != nil {
		return err
	}

	// note: perform even if OTP is disabled to ensure that there are no dangling old records
	for _, collection := range authCollections {
		minValidDate, err := types.ParseDateTime(time.Now().Add(-1 * collection.OTP.DurationTime()))
		if err != nil {
			return err
		}

		items := []*Record{}

		err = app.RecordQuery(CollectionNameOTPs).
			AndWhere(dbx.HashExp{"collectionRef": collection.Id}).
			AndWhere(dbx.NewExp("[[created]] < {:date}", dbx.Params{"date": minValidDate})).
			All(&items)
		if err != nil {
			return err
		}

		for _, item := range items {
			err = app.Delete(item)
			if err != nil {
				return err
			}
		}
	}

	return nil
}
