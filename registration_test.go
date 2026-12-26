package mcpworker

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRegistrationUsesScopedToken(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "PUT" || r.URL.Path != "/admin/registrations/image" || r.Header.Get("Authorization") != "Bearer scoped" || r.Header.Get("X-Admin-Token") != "" {
			t.Error("registration scope")
		}
		var body Registration
		if json.NewDecoder(r.Body).Decode(&body) != nil || body.Generation != 2 || len(body.Tools) != 1 || body.Tools[0].Handler != "draw" {
			t.Error("registration payload")
		}
		w.WriteHeader(409)
	}))
	defer server.Close()
	c, err := NewClient(Config{BaseURL: server.URL, Token: "runtime", InstanceID: "i"})
	if err != nil {
		t.Fatal(err)
	}
	req := Registration{Generation: 2, Tools: []CatalogTool{{Name: "draw", Handler: "draw", InputSchema: json.RawMessage(`{"type":"object"}`)}}}
	if e := c.Register(t.Context(), "image", "scoped", req); e == nil {
		t.Fatal("stale registration accepted")
	}
	for _, id := range []string{"..", "x/y", ""} {
		if c.Register(t.Context(), id, "scoped", req) == nil {
			t.Error("invalid destination")
		}
	}
	if c.Register(t.Context(), "image", "runtime", req) == nil {
		t.Error("runtime token used for registration")
	}
}
