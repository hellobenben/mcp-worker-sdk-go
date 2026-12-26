package mcpworker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// Error is a typed Worker API error. Status is the HTTP status code, or 0 for
// transport failures. Message never contains the raw response body or request
// credentials.
type Error struct {
	Status    int    // HTTP status, 0 for transport errors
	Code      string // protocol error code, e.g. "stale_generation"
	Message   string
	RequestID string
}

func (e *Error) Error() string {
	var b strings.Builder
	b.WriteString("mcpworker: ")
	if e.Status != 0 {
		fmt.Fprintf(&b, "HTTP %d ", e.Status)
	}
	if e.Code != "" {
		b.WriteString(e.Code)
	}
	if e.Message != "" {
		if e.Code != "" || e.Status != 0 {
			b.WriteString(": ")
		}
		b.WriteString(e.Message)
	}
	if e.RequestID != "" {
		b.WriteString(" (requestId=")
		b.WriteString(e.RequestID)
		b.WriteString(")")
	}
	return b.String()
}

// IsCode reports whether err is or wraps an *Error with the given protocol
// error code.
func IsCode(err error, code string) bool {
	var apiErr *Error
	if errors.As(err, &apiErr) {
		return apiErr.Code == code
	}
	return false
}

// Retryable reports whether err is worth retrying: transport errors (status 0),
// HTTP 429 and HTTP 5xx are retryable; protocol 4xx errors and context
// cancellation are not.
func Retryable(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var apiErr *Error
	if !errors.As(err, &apiErr) {
		return false
	}
	return apiErr.Status == 0 || apiErr.Status == 429 || apiErr.Status >= 500
}

type errorEnvelope struct {
	Error struct {
		Code      string `json:"code"`
		Message   string `json:"message"`
		RequestID string `json:"requestId"`
	} `json:"error"`
}

// parseError converts a non-2xx response body into a typed *Error. Only the
// structured error fields are kept; arbitrary body content is never copied.
func parseError(status int, data []byte, fallbackRequestID string) *Error {
	apiErr := &Error{Status: status, RequestID: fallbackRequestID}
	var env errorEnvelope
	if err := json.Unmarshal(data, &env); err == nil && env.Error.Code != "" {
		apiErr.Code = env.Error.Code
		apiErr.Message = env.Error.Message
		if env.Error.RequestID != "" {
			apiErr.RequestID = env.Error.RequestID
		}
		return apiErr
	}
	apiErr.Code = "http_error"
	apiErr.Message = fmt.Sprintf("gateway returned HTTP %d", status)
	return apiErr
}
