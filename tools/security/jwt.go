package security

import (
	"errors"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// ParseUnverifiedJWT parses JWT and returns its claims
// but DOES NOT verify the signature.
//
// It verifies only the exp, iat and nbf claims.
func ParseUnverifiedJWT(token string) (jwt.MapClaims, error) {
	claims := jwt.MapClaims{}

	parser := &jwt.Parser{}
	_, _, err := parser.ParseUnverified(token, claims)

	if err == nil {
		err = jwt.NewValidator(jwt.WithIssuedAt()).Validate(claims)
	}

	return claims, err
}

// ParseJWT verifies and parses JWT and returns its claims.
func ParseJWT(token string, verificationKey string) (jwt.MapClaims, error) {
	parser := jwt.NewParser(jwt.WithValidMethods([]string{"HS256"}))

	parsedToken, err := parser.Parse(token, func(t *jwt.Token) (any, error) {
		return []byte(verificationKey), nil
	})
	if err != nil {
		return nil, err
	}

	if claims, ok := parsedToken.Claims.(jwt.MapClaims); ok && parsedToken.Valid {
		return claims, nil
	}

	return nil, errors.New("unable to parse token")
}

// NewJWT generates and returns new HS256 signed JWT.
func NewJWT(payload jwt.MapClaims, signingKey string, duration time.Duration) (string, error) {
	// note: use the legacy int64 exp claim encoding to preserve the output
	// of the pre-existing callers (e.g. the JSVM $security.createJWT bind
	// and its expected hardcoded tokens)
	claims := jwt.MapClaims{
		// @todo consider with the refactoring to either remove the
		// duration argument or make it always take precedence?
		"exp": time.Now().Add(duration).Unix(),
	}

	for k, v := range payload {
		claims[k] = v
	}

	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(signingKey))
}

// NewJWTWithExpiration generates and returns new HS256 signed JWT
// together with its effective expiration time (UTC, truncated to seconds
// to match the "exp" claim granularity).
//
// The returned expiration is always the one embedded in the token,
// including when the payload explicitly overrides the "exp" claim.
func NewJWTWithExpiration(payload jwt.MapClaims, signingKey string, duration time.Duration) (string, time.Time, error) {
	exp := time.Now().Add(duration).UTC()

	claims := jwt.MapClaims{
		"exp": float64(exp.Unix()),
	}

	for k, v := range payload {
		claims[k] = v
	}

	// the payload may have overridden the "exp" claim - return the
	// actual expiration instead of the requested duration one
	if expUnix, err := claims.GetExpirationTime(); err != nil {
		return "", time.Time{}, err
	} else if expUnix != nil {
		// note: the exp claim is truncated to seconds by the JWT library
		exp = time.Unix(expUnix.Unix(), 0).UTC()
	}

	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(signingKey))
	if err != nil {
		return "", time.Time{}, err
	}

	return token, exp, nil
}
