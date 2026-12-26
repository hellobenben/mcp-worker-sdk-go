package mcpworker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestErrorFormattingAndClassification(t *testing.T) {
	err := &Error{Status: 409, Code: "stale_generation", Message: "generation is stale", RequestID: "complete-2"}
	msg := err.Error()
	for _, want := range []string{"409", "stale_generation", "generation is stale", "complete-2"} {
		if !strings.Contains(msg, want) {
			t.Errorf("Error() = %q, missing %q", msg, want)
		}
	}

	if IsCode(err, "stale_generation") != true {
		t.Error("IsCode direct should be true")
	}
	if IsCode(fmt.Errorf("wrapped: %w", err), "stale_generation") != true {
		t.Error("IsCode wrapped should be true")
	}
	if IsCode(err, "lease_expired") {
		t.Error("IsCode other code should be false")
	}
	if IsCode(nil, "stale_generation") {
		t.Error("IsCode(nil) should be false")
	}
	if IsCode(errors.New("plain"), "stale_generation") {
		t.Error("IsCode(non-Error) should be false")
	}

	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"transport", &Error{Status: 0, Code: "transport", Message: "dial failed"}, true},
		{"timeout", &Error{Status: 0, Code: "timeout", Message: "request timed out"}, true},
		{"429", &Error{Status: 429, Code: "backoff"}, true},
		{"500", &Error{Status: 500, Code: "internal"}, true},
		{"503", &Error{Status: 503, Code: "unavailable"}, true},
		{"400", &Error{Status: 400, Code: "invalid_request"}, false},
		{"401", &Error{Status: 401, Code: "unauthorized"}, false},
		{"403", &Error{Status: 403, Code: "forbidden"}, false},
		{"404", &Error{Status: 404, Code: "not_found"}, false},
		{"409", &Error{Status: 409, Code: "conflict"}, false},
		{"410", &Error{Status: 410, Code: "claim_expired"}, false},
		{"302", &Error{Status: 302, Code: "redirect"}, false},
		{"context cancelled", context.Canceled, false},
		{"context deadline", context.DeadlineExceeded, false},
		{"plain error", errors.New("boom"), false},
		{"wrapped 503", fmt.Errorf("wrapped: %w", &Error{Status: 503, Code: "internal"}), true},
		{"wrapped 409", fmt.Errorf("wrapped: %w", &Error{Status: 409, Code: "conflict"}), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Retryable(tc.err); got != tc.want {
				t.Errorf("Retryable(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}
