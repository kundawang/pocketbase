package core

import (
	"errors"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/pocketbase/pocketbase/tools/security"
)

// Supported record token types
const (
	TokenTypeAuth          = "auth"
	TokenTypeFile          = "file"
	TokenTypeVerification  = "verification"
	TokenTypePasswordReset = "passwordReset"
	TokenTypeEmailChange   = "emailChange"
)

// List with commonly used record token claims
const (
	TokenClaimId           = "id"
	TokenClaimType         = "type"
	TokenClaimCollectionId = "collectionId"
	TokenClaimEmail        = "email"
	TokenClaimNewEmail     = "newEmail"
	TokenClaimRefreshable  = "refreshable"
)

// Common token related errors
var (
	ErrNotAuthRecord     = errors.New("not an auth collection record")
	ErrMissingSigningKey = errors.New("missing or invalid signing key")
)

// MaxStaticAuthTokenDuration is the maximum supported custom static auth token duration.
//
// It is the same as the max allowed auth token duration from the collection settings
// (~3y) and serves as an upper bound for the custom duration argument of
// [Record.NewStaticAuthToken] to prevent seconds -> [time.Duration] overflows
// (e.g. overflowing values would otherwise wrap around to a negative duration
// and silently fallback to the collection default duration).
const MaxStaticAuthTokenDuration = 94670856 * time.Second // ~3y

// NewStaticAuthToken generates and returns a new static record authentication token.
//
// Static auth tokens are similar to the regular auth tokens, but are
// non-refreshable and support custom duration.
//
// Zero or negative duration will fallback to the duration from the auth collection settings.
//
// Durations greater than [MaxStaticAuthTokenDuration] are clamped to it.
func (m *Record) NewStaticAuthToken(duration time.Duration) (string, error) {
	token, _, err := m.NewStaticAuthTokenWithExpiration(duration)
	return token, err
}

// NewStaticAuthTokenWithExpiration is the same as [Record.NewStaticAuthToken]
// but it also returns the token's actual expiration time (UTC).
//
// The returned expiration always matches the token "exp" claim, including
// when a zero or negative duration fallbacks to the auth collection settings.
func (m *Record) NewStaticAuthTokenWithExpiration(duration time.Duration) (string, time.Time, error) {
	return m.newAuthTokenWithExpiration(duration, false)
}

// NewAuthToken generates and returns a new record authentication token.
func (m *Record) NewAuthToken() (string, error) {
	token, _, err := m.newAuthTokenWithExpiration(0, true)
	return token, err
}

// NewAuthTokenWithExpiration is the same as [Record.NewAuthToken]
// but it also returns the token's actual expiration time (UTC).
func (m *Record) NewAuthTokenWithExpiration() (string, time.Time, error) {
	return m.newAuthTokenWithExpiration(0, true)
}

func (m *Record) newAuthTokenWithExpiration(duration time.Duration, refreshable bool) (string, time.Time, error) {
	if !m.Collection().IsAuth() {
		return "", time.Time{}, ErrNotAuthRecord
	}

	key := (m.TokenKey() + m.Collection().AuthToken.Secret)
	if key == "" {
		return "", time.Time{}, ErrMissingSigningKey
	}

	claims := jwt.MapClaims{
		TokenClaimType:         TokenTypeAuth,
		TokenClaimId:           m.Id,
		TokenClaimCollectionId: m.Collection().Id,
		TokenClaimRefreshable:  refreshable,
	}

	if duration <= 0 {
		duration = m.Collection().AuthToken.DurationTime()
	}

	// note: static tokens support custom duration but it is still bounded to
	// prevent an overflowed custom value to result in an unintended expiration
	if duration > MaxStaticAuthTokenDuration {
		duration = MaxStaticAuthTokenDuration
	}

	return security.NewJWTWithExpiration(claims, key, duration)
}

// NewVerificationToken generates and returns a new record verification token.
func (m *Record) NewVerificationToken() (string, error) {
	if !m.Collection().IsAuth() {
		return "", ErrNotAuthRecord
	}

	key := (m.TokenKey() + m.Collection().VerificationToken.Secret)
	if key == "" {
		return "", ErrMissingSigningKey
	}

	return security.NewJWT(
		jwt.MapClaims{
			TokenClaimType:         TokenTypeVerification,
			TokenClaimId:           m.Id,
			TokenClaimCollectionId: m.Collection().Id,
			TokenClaimEmail:        m.Email(),
		},
		key,
		m.Collection().VerificationToken.DurationTime(),
	)
}

// NewPasswordResetToken generates and returns a new auth record password reset request token.
func (m *Record) NewPasswordResetToken() (string, error) {
	if !m.Collection().IsAuth() {
		return "", ErrNotAuthRecord
	}

	key := (m.TokenKey() + m.Collection().PasswordResetToken.Secret)
	if key == "" {
		return "", ErrMissingSigningKey
	}

	return security.NewJWT(
		jwt.MapClaims{
			TokenClaimType:         TokenTypePasswordReset,
			TokenClaimId:           m.Id,
			TokenClaimCollectionId: m.Collection().Id,
			TokenClaimEmail:        m.Email(),
		},
		key,
		m.Collection().PasswordResetToken.DurationTime(),
	)
}

// NewEmailChangeToken generates and returns a new auth record change email request token.
func (m *Record) NewEmailChangeToken(newEmail string) (string, error) {
	if !m.Collection().IsAuth() {
		return "", ErrNotAuthRecord
	}

	key := (m.TokenKey() + m.Collection().EmailChangeToken.Secret)
	if key == "" {
		return "", ErrMissingSigningKey
	}

	return security.NewJWT(
		jwt.MapClaims{
			TokenClaimType:         TokenTypeEmailChange,
			TokenClaimId:           m.Id,
			TokenClaimCollectionId: m.Collection().Id,
			TokenClaimEmail:        m.Email(),
			TokenClaimNewEmail:     newEmail,
		},
		key,
		m.Collection().EmailChangeToken.DurationTime(),
	)
}

// NewFileToken generates and returns a new record private file access token.
func (m *Record) NewFileToken() (string, error) {
	if !m.Collection().IsAuth() {
		return "", ErrNotAuthRecord
	}

	key := (m.TokenKey() + m.Collection().FileToken.Secret)
	if key == "" {
		return "", ErrMissingSigningKey
	}

	return security.NewJWT(
		jwt.MapClaims{
			TokenClaimType:         TokenTypeFile,
			TokenClaimId:           m.Id,
			TokenClaimCollectionId: m.Collection().Id,
		},
		key,
		m.Collection().FileToken.DurationTime(),
	)
}
