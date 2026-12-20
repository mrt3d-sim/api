// Package authtest plays the identity service `auth` in tests, with a key made at run time.
package authtest

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/mrt3d-sim/api/internal/auth"
)

const (
	// Issuer is the `iss` of every token.
	Issuer = "http://auth.test"
	// UserID is the account of every token, Login its name.
	UserID = "019bd3a1-6f0e-7c3a-9d2b-5a1c0e7f4b22"
	Login  = "operator.one"
	keyID  = "test"
)

// Auth serves a key set at JWKSURL and signs tokens with its key.
type Auth struct {
	JWKSURL string
	key     *ecdsa.PrivateKey
}

// New starts the key set server; it lives as long as the test binary.
func New() *Auth {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		panic(err)
	}
	point, err := key.PublicKey.Bytes()
	if err != nil {
		panic(err)
	}
	b64 := base64.RawURLEncoding.EncodeToString
	set := fmt.Sprintf(`{"keys":[{"kty":"EC","crv":"P-256","use":"sig","alg":"ES256","kid":%q,"x":%q,"y":%q}]}`,
		keyID, b64(point[1:33]), b64(point[33:]))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(set))
	}))
	return &Auth{JWKSURL: srv.URL, key: key}
}

// Verifier returns a new verifier of the tokens of a.
func (a *Auth) Verifier() *auth.Verifier {
	v, err := auth.New(context.Background(), Issuer, a.JWKSURL, slog.New(slog.DiscardHandler))
	if err != nil {
		panic(err)
	}
	return v
}

// Sign returns an access token with the given version and permissions.
func (a *Auth) Sign(ver int64, perms ...string) string {
	return a.SignFor(UserID, ver, perms...)
}

// SignFor is Sign for another account.
func (a *Auth) SignFor(user string, ver int64, perms ...string) string {
	now := time.Now()
	t := jwt.NewWithClaims(jwt.SigningMethodES256, jwt.MapClaims{
		"iss": Issuer, "aud": "mrt3d-sim", "sub": user, "ver": ver, "login": Login, "perms": perms,
		"iat": now.Unix(), "exp": now.Add(10 * time.Minute).Unix(),
	})
	t.Header["typ"], t.Header["kid"] = "at+jwt", keyID
	signed, err := t.SignedString(a.key)
	if err != nil {
		panic(err)
	}
	return signed
}
