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
		if !bearer {
			raw, _ = c.Cookie(in.SecurityScheme.Name)
			if raw != "" && !slices.Contains(origins, c.GetHeader("Origin")) {
				return refuse(c, http.StatusForbidden, contracts.ReasonKeyOrigin, "this origin may not control the simulation")
			}
		}
		var claims auth.Claims
		err := auth.ErrInvalid
		switch {
		case v == nil:
			err = auth.ErrUnavailable
		case raw != "":
			claims, err = v.Verify(raw)
		}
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

func refuse(c *gin.Context, status int, reason contracts.ReasonKey, msg string) error {
	writeError(c, status, reason, msg)
	return errRefused
}
