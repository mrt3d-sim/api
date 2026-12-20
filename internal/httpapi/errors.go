package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"strings"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/mrt3d-sim/api/internal/contracts"
)

func writeError(c *gin.Context, status int, reason contracts.ReasonKey, msg string) {
	c.Set(resultKey, string(reason))
	c.AbortWithStatusJSON(status, contracts.ErrorBody{Reason: reason, Message: msg})
}

func writeCorrelatedError(c *gin.Context, status int, reason contracts.ReasonKey, msg string, id uuid.UUID) {
	c.Set(resultKey, string(reason))
	c.AbortWithStatusJSON(status, contracts.ErrorBody{Reason: reason, Message: msg, CorrelationId: &id})
}

func writeInvalid(c *gin.Context, details []contracts.ErrorDetail) {
	if len(details) == 0 {
		details = []contracts.ErrorDetail{{Path: "", Reason: "invalid"}}
	}
	d := details[0]
	msg := fmt.Sprintf("request validation failed: %s", d.Reason)
	if d.Path != "" {
		msg = fmt.Sprintf("request validation failed at %s: %s", d.Path, d.Reason)
	}
	c.Set(resultKey, string(contracts.ReasonKeyInvalidRequest))
	c.AbortWithStatusJSON(http.StatusBadRequest, contracts.ErrorBody{
		Reason: contracts.ReasonKeyInvalidRequest, Message: msg, Details: &details,
	})
}

// validationPrefix marks a validator message that carries JSON-encoded details. The gin
// middleware hands its ErrorHandler only a string, so MultiErrorHandler encodes them.
const validationPrefix = "validation-details:"

type validationError struct {
	details []contracts.ErrorDetail
}

func (e validationError) Error() string {
	b, _ := json.Marshal(e.details)
	return validationPrefix + string(b)
}

func multiErrorHandler(me openapi3.MultiError) error {
	var details []contracts.ErrorDetail
	for _, err := range me {
		details = append(details, errorDetails(err)...)
	}
	return validationError{details: details}
}

func validatorErrorHandler(c *gin.Context, msg string, status int) {
	if status == http.StatusNotFound {
		writeError(c, http.StatusNotFound, contracts.ReasonKeyNotFound, "route not found")
		return
	}
	var details []contracts.ErrorDetail
	if raw, ok := strings.CutPrefix(msg, validationPrefix); ok {
		_ = json.Unmarshal([]byte(raw), &details)
	}
	writeInvalid(c, details)
}

// bindErrorHandler handles parameter binding errors of the generated wrapper; the validator
// normally rejects such input first.
func bindErrorHandler(c *gin.Context, err error, _ int) {
	writeInvalid(c, []contracts.ErrorDetail{{Path: "", Reason: "type"}})
}

var unsupportedProperty = regexp.MustCompile(`property "([^"]+)" is unsupported`)

// errorDetails maps one validator error to details: path is a JSON pointer into the body, or
// "/<name>" for a parameter; reason is the failing schema keyword.
func errorDetails(err error) []contracts.ErrorDetail {
	var tooBig *http.MaxBytesError
	if errors.As(err, &tooBig) {
		return []contracts.ErrorDetail{{Path: "", Reason: "maxBytes"}}
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return []contracts.ErrorDetail{{Path: "", Reason: "timeout"}}
	}
	var re *openapi3filter.RequestError
	if !errors.As(err, &re) {
		return []contracts.ErrorDetail{{Path: "", Reason: "invalid"}}
	}
	prefix := ""
	if re.Parameter != nil {
		prefix = "/" + escapePointer(re.Parameter.Name)
	}
	var pe *openapi3filter.ParseError
	switch {
	case re.Err == nil || errors.Is(re.Err, openapi3filter.ErrInvalidRequired) || errors.Is(re.Err, openapi3filter.ErrInvalidEmptyValue):
		return []contracts.ErrorDetail{{Path: prefix, Reason: "required"}}
	case errors.As(re.Err, &pe):
		reason := "parse"
		if re.Parameter != nil {
			reason = "type"
		}
		return []contracts.ErrorDetail{{Path: prefix, Reason: reason}}
	}
	leaves := schemaLeaves(re.Err)
	if len(leaves) == 0 {
		return []contracts.ErrorDetail{{Path: prefix, Reason: "invalid"}}
	}
	out := make([]contracts.ErrorDetail, 0, len(leaves))
	for _, se := range leaves {
		path := prefix
		for _, p := range se.JSONPointer() {
			path += "/" + escapePointer(p)
		}
		reason := se.SchemaField
		if m := unsupportedProperty.FindStringSubmatch(se.Reason); m != nil {
			path += "/" + escapePointer(m[1])
			reason = "additionalProperties"
		}
		if reason == "" {
			reason = "invalid"
		}
		out = append(out, contracts.ErrorDetail{Path: path, Reason: reason})
	}
	return out
}

// schemaLeaves returns the innermost schema errors below err (oneOf and nested errors unwrapped).
func schemaLeaves(err error) []*openapi3.SchemaError {
	switch e := err.(type) {
	case nil:
		return nil
	case openapi3.MultiError:
		var out []*openapi3.SchemaError
		for _, x := range e {
			out = append(out, schemaLeaves(x)...)
		}
		return out
	case *openapi3.SchemaError:
		if inner := schemaLeaves(e.Origin); len(inner) > 0 {
			return inner
		}
		return []*openapi3.SchemaError{e}
	case interface{ Unwrap() []error }:
		var out []*openapi3.SchemaError
		for _, x := range e.Unwrap() {
			out = append(out, schemaLeaves(x)...)
		}
		return out
	}
	return schemaLeaves(errors.Unwrap(err))
}

func escapePointer(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, "~", "~0"), "/", "~1")
}
