package httpapi

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"

	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/gin-gonic/gin"
	ginmw "github.com/oapi-codegen/gin-middleware"

	"github.com/mrt3d-sim/api/internal/auth"
	"github.com/mrt3d-sim/api/internal/contracts"
)

// userKey holds the login of a verified access token in the gin context.
const userKey = "user"

// maxTokens bounds the signature checks of one request; a browser sends one access cookie, or a few when another
// site below the same domain sets them too.
const maxTokens = 20

var errRefused = errors.New("httpapi: not authorized")

// authenticate checks the access token of every operation that names a security scheme in the
// contract; the scopes there are the permissions it needs. It writes the answer itself, because
// the validator hands on only a string.
func authenticate(v *auth.Verifier, origins []string) openapi3filter.AuthenticationFunc {
	return func(ctx context.Context, in *openapi3filter.AuthenticationInput) error {
		c := ginmw.GetGinContext(ctx)
		kind, raw, _ := strings.Cut(c.GetHeader("Authorization"), " ")
		bearer := strings.EqualFold(kind, "Bearer")
		// The validator asks once per scheme; only the one of the credential sent answers, bearer first.
		if bearer != (in.SecurityScheme.Type == "http") {
			return errRefused
		}
		tokens := []string{raw}
		if !bearer {
			tokens = nil
			for _, cookie := range c.Request.CookiesNamed(in.SecurityScheme.Name) {
				tokens = append(tokens, cookie.Value)
			}
		}
		tokens = slices.DeleteFunc(tokens, func(t string) bool { return t == "" })
		if !bearer && len(tokens) > 0 && !slices.Contains(origins, c.GetHeader("Origin")) {
			return refuse(c, http.StatusForbidden, contracts.ReasonKeyOrigin, "this origin may not control the simulation")
		}
		claims, err := verifyFirst(v, tokens[:min(len(tokens), maxTokens)])
		c.Set(userKey, claims.Login)
		switch {
		case errors.Is(err, auth.ErrUnavailable):
			return refuse(c, http.StatusServiceUnavailable, contracts.ReasonKeyAuthUnavailable,
				"no keys to check the access token with")
		case errors.Is(err, auth.ErrStale):
			return refuse(c, http.StatusUnauthorized, contracts.ReasonKeyTokenStale,
				"the access token was issued before a change of rights")
		case err != nil:
			return refuse(c, http.StatusUnauthorized, contracts.ReasonKeyUnauthenticated, "sign in to control the simulation")
		}
		for _, perm := range in.Scopes {
			if !slices.Contains(claims.Perms, perm) {
				return refuse(c, http.StatusForbidden, contracts.ReasonKeyPermissionDenied, "this needs the permission "+perm)
			}
		}
		return nil
	}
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

func refuse(c *gin.Context, status int, reason contracts.ReasonKey, msg string) error {
	writeError(c, status, reason, msg)
	return errRefused
}
