package httpapi

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/gin-gonic/gin"
	ginmw "github.com/oapi-codegen/gin-middleware"
	"golang.org/x/time/rate"

	"github.com/mrt3d-sim/api/internal/auth"
	"github.com/mrt3d-sim/api/internal/contracts"
)

// userKey holds the login of a verified access token in the gin context.
const userKey = "user"

// maxTokens bounds the signature checks of one request; a browser sends one access cookie, or a few when another
// site below the same domain sets them too.
const maxTokens = 20

var ginPath = strings.NewReplacer("{", ":", "}", "")

// authenticate checks the access token of every operation with a security block in the contract, before anything
// reads the body, and the limit of the account; the scopes there are the permissions the operation needs.
func authenticate(spec *openapi3.T, v *auth.Verifier, origins []string) gin.HandlerFunc {
	needs := map[string]openapi3.SecurityRequirement{}
	for path, item := range spec.Paths.Map() {
		for method, op := range item.Operations() {
			if op.Security == nil {
				continue
			}
			schemes := openapi3.SecurityRequirement{}
			for _, scheme := range *op.Security {
				maps.Copy(schemes, scheme)
			}
			needs[method+" "+ginPath.Replace(path)] = schemes
		}
	}
	limit := accountLimiter{accounts: map[string]*rate.Limiter{}}
	return func(c *gin.Context) {
		need, ok := needs[c.Request.Method+" "+c.FullPath()]
		if !ok {
			return
		}
		kind, raw, _ := strings.Cut(c.GetHeader("Authorization"), " ")
		scheme, bearer := "session", strings.EqualFold(kind, "Bearer")
		if bearer {
			scheme = "bearer"
		}
		tokens := []string{raw}
		if !bearer {
			tokens = nil
			for _, cookie := range c.Request.CookiesNamed(spec.Components.SecuritySchemes[scheme].Value.Name) {
				tokens = append(tokens, cookie.Value)
			}
		}
		perms, listed := need[scheme]
		tokens = slices.DeleteFunc(tokens, func(t string) bool { return t == "" || !listed })
		if !bearer && len(tokens) > 0 && !slices.Contains(origins, c.GetHeader("Origin")) {
			writeError(c, http.StatusForbidden, contracts.ReasonKeyOrigin, "this origin may not control the simulation")
			return
		}
		claims, err := verifyFirst(v, tokens[:min(len(tokens), maxTokens)])
		c.Set(userKey, claims.Login)
		switch {
		case errors.Is(err, auth.ErrUnavailable):
			writeError(c, http.StatusServiceUnavailable, contracts.ReasonKeyAuthUnavailable,
				"no keys to check the access token with")
			return
		case errors.Is(err, auth.ErrStale):
			writeError(c, http.StatusUnauthorized, contracts.ReasonKeyTokenStale,
				"the access token was issued before a change of rights")
			return
		case err != nil:
			writeError(c, http.StatusUnauthorized, contracts.ReasonKeyUnauthenticated, "sign in to control the simulation")
			return
		}
		for _, perm := range perms {
			if !slices.Contains(claims.Perms, perm) {
				writeError(c, http.StatusForbidden, contracts.ReasonKeyPermissionDenied, "this needs the permission "+perm)
				return
			}
		}
		if !limit.allow(claims.Subject) {
			c.Header("Retry-After", "1")
			writeError(c, http.StatusTooManyRequests, contracts.ReasonKeyRateLimited, "too many controls from this account")
		}
	}
}

// authenticated makes the validator refuse an operation with a security block that authenticate has not seen.
func authenticated(ctx context.Context, _ *openapi3filter.AuthenticationInput) error {
	if _, ok := ginmw.GetGinContext(ctx).Get(userKey); !ok {
		return errors.New("httpapi: not authenticated")
	}
	return nil
}

// verifyFirst returns the claims of the first token that counts, as auth does: one that somebody else set does not
// hide it. If none counts, a stale one decides, because a new token helps there.
func verifyFirst(v *auth.Verifier, tokens []string) (auth.Claims, error) {
	if v == nil {
		return auth.Claims{}, auth.ErrUnavailable
	}
	var stale auth.Claims
	refused := auth.ErrInvalid
	for _, raw := range tokens {
		claims, err := v.Verify(raw)
		switch {
		case err == nil || errors.Is(err, auth.ErrUnavailable):
			return claims, err
		case errors.Is(err, auth.ErrStale):
			stale, refused = claims, err
		}
	}
	return stale, refused
}
