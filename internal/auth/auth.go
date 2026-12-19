// Package auth verifies access tokens of the identity service `auth` with its published keys.
package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/MicahParks/keyfunc/v3"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"golang.org/x/time/rate"
)

const (
	audience  = "mrt3d-sim"
	tokenType = "at+jwt"
	leeway    = 30 * time.Second
	// fetchTimeout also bounds how long a request with an unknown key id waits.
	fetchTimeout    = 2 * time.Second
	refreshInterval = 5 * time.Minute
	unknownKeyEvery = time.Minute
	// floorLife outlives every token issued before a change of rights (10 minutes plus leeway).
	floorLife = 15 * time.Minute
)

var (
	// ErrInvalid means the token does not count: malformed, expired, or not signed by auth for us.
	ErrInvalid = errors.New("auth: invalid access token")
	// ErrStale means the rights of the account changed after the token was issued.
	ErrStale = errors.New("auth: stale access token")
	// ErrUnavailable means no keys were ever fetched, so no token can be checked.
	ErrUnavailable = errors.New("auth: no keys")
)

// Claims are the claims of an access token that the api uses.
type Claims struct {
	jwt.RegisteredClaims
	Ver   int64    `json:"ver"`
	Login string   `json:"login"`
	Perms []string `json:"perms"`
}

type floor struct {
	version int64
	until   time.Time
}

// Verifier checks access tokens and keeps the lowest `ver` that still counts per account.
type Verifier struct {
	keys   keyfunc.Keyfunc
	parser *jwt.Parser
	now    func() time.Time

	mu     sync.Mutex
	floors map[uuid.UUID]floor
}

// New fetches the key set once and refreshes it until ctx ends. An auth that is down is no error:
// the first token with an unknown key id fetches again.
func New(ctx context.Context, issuer, jwksURL string, log *slog.Logger) (*Verifier, error) {
	keys, err := keyfunc.NewDefaultOverrideCtx(ctx, []string{jwksURL}, keyfunc.Override{
		HTTPTimeout:       fetchTimeout,
		RateLimitWaitMax:  fetchTimeout,
		RefreshInterval:   refreshInterval,
		RefreshUnknownKID: rate.NewLimiter(rate.Every(unknownKeyEvery), 1),
		RefreshErrorHandlerFunc: func(string) func(context.Context, error) {
			return func(ctx context.Context, err error) {
				log.WarnContext(ctx, "keys of auth not fetched", "err", err)
			}
		},
	})
	if err != nil {
		return nil, fmt.Errorf("auth: key set: %w", err)
	}
	v := &Verifier{keys: keys, now: time.Now, floors: map[uuid.UUID]floor{}}
	v.parser = jwt.NewParser(
		jwt.WithValidMethods([]string{jwt.SigningMethodES256.Alg()}),
		jwt.WithIssuer(issuer),
		jwt.WithAudience(audience),
		jwt.WithExpirationRequired(),
		jwt.WithLeeway(leeway),
		jwt.WithTimeFunc(func() time.Time { return v.now() }),
	)
	return v, nil
}

// Verify returns the claims of raw, or ErrInvalid, ErrStale (with the claims) or ErrUnavailable.
func (v *Verifier) Verify(raw string) (Claims, error) {
	var claims Claims
	_, err := v.parser.ParseWithClaims(raw, &claims, func(t *jwt.Token) (any, error) {
		if t.Header["typ"] != tokenType {
			return nil, errors.New("not an access token")
		}
		return v.keys.Keyfunc(t)
	})
	if err != nil {
		if set, kerr := v.keys.VerificationKeySet(context.Background()); kerr != nil || len(set.Keys) == 0 {
			return Claims{}, ErrUnavailable
		}
		return Claims{}, errors.Join(ErrInvalid, err)
	}
	user, err := uuid.Parse(claims.Subject)
	if err != nil {
		return Claims{}, errors.Join(ErrInvalid, err)
	}
	v.mu.Lock()
	f, ok := v.floors[user]
	v.mu.Unlock()
	if ok && claims.Ver < f.version && v.now().Before(f.until) {
		return claims, ErrStale
	}
	return claims, nil
}

// ApplyEvent raises the floor of the account named in a `user.*` event (contract auth/asyncapi.yaml).
func (v *Verifier) ApplyEvent(body []byte) error {
	var ev struct {
		UserID          uuid.UUID `json:"user_id"`
		SecurityVersion int64     `json:"security_version"`
	}
	if err := json.Unmarshal(body, &ev); err != nil {
		return fmt.Errorf("auth: decode user event: %w", err)
	}
	if ev.UserID == uuid.Nil || ev.SecurityVersion < 1 {
		return errors.New("auth: user event without user_id or security_version")
	}
	now := v.now()
	v.mu.Lock()
	defer v.mu.Unlock()
	for id, f := range v.floors {
		if !now.Before(f.until) {
			delete(v.floors, id)
		}
	}
	v.floors[ev.UserID] = floor{
		version: max(ev.SecurityVersion, v.floors[ev.UserID].version),
		until:   now.Add(floorLife),
	}
	return nil
}
