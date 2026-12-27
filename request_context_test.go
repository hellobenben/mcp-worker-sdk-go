package mcpworker

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
)

func TestRequestContext(t *testing.T) {
	var cases []struct {
		Name, Wire string
		Valid      bool
	}
	data, err := os.ReadFile("testdata/request-context.json")
	if err != nil || json.Unmarshal(data, &cases) != nil || len(cases) == 0 {
		t.Fatal("fixture")
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			raw := fmt.Sprintf(`{"route":"route","grantId":"g","headers":{},"requestContext":%s}`, c.Wire)
			var ctx TaskContext
			if err := json.Unmarshal([]byte(raw), &ctx); (err == nil) != c.Valid {
				t.Fatal("wrong acceptance")
			}
			if c.Valid {
				encoded, _ := json.Marshal(ctx)
				assertJSONEqual(t, []byte(raw), encoded)
				for _, protocol := range []string{"generation", "http", "mcp"} {
					for _, delivery := range []bool{true, false} {
						for _, present := range []bool{true, false} {
							task := makeTask("task", "dest", 1)
							if delivery {
								task.Input.Context.Headers = nil
								task.Input.Tool.Name = "@delivery"
								task.Input.Tool.UpstreamName = "@delivery"
								task.Input.Context.Route = "@delivery"
								task.Input.Context.GrantID = "@delivery"
							}
							if present {
								encoded, _ := json.Marshal(ctx)
								json.Unmarshal(encoded, &task.Input.Context)
							}
							if task.validContext(protocol) != (protocol == "generation" && delivery && !present || !delivery && present == (protocol == "generation")) {
								t.Errorf("protocol %s delivery %v present %v", protocol, delivery, present)
							}
						}
					}
				}
			}
		})
	}
}

func TestGenerationClaimAndTakeover(t *testing.T) {
	for _, op := range []string{"claim", "takeover"} {
		for _, member := range []string{`"requestContext":{"userId":"9007199254740993","budgetId":"aaaabbbb-0000-4000-8000-000000000001","rootRequestId":"aaaabbbb-0000-4000-8000-000000000002","artifactContext":"aaaabbbb-0000-4000-8000-000000000003"}`, `"requestContext":{},"requestContext":null`} {
			raw := `{"input":{"context":{` + member + `}}}`
			if op == "claim" {
				raw = `{"items":[` + raw + "," + raw + `]}`
			}
			c, _, _ := newClientServer(t, func(w http.ResponseWriter, r *http.Request, _ []byte) { w.Write([]byte(raw)) })
			var task ClaimedTask
			var err error
			if op == "claim" {
				var batch ClaimResponse
				batch, err = c.Claim(t.Context(), ClaimRequest{})
				if err == nil {
					task = batch.Items[0]
					batch.Items[1].Input.Context.RequestContext.UserID = "other"
				}
			} else {
				task, err = c.Takeover(t.Context(), TakeoverRequest{})
			}
			if strings.Contains(member, "null") {
				if err == nil || strings.Contains(err.Error(), "requestContext") {
					t.Fatal("duplicate or unsafe response")
				}
			} else if err != nil || task.Input.Context.RequestContext.UserID != "9007199254740993" || len(task.Input.Context.Headers) != 0 {
				t.Fatal("identity lost")
			}
		}
	}
}

func TestRepeatedTaskContextIsInvalid(t *testing.T) {
	var input TaskInput
	if json.Unmarshal([]byte(`{"context":{"route":"first"},"context":{"route":"second"}}`), &input) == nil {
		t.Fatal("duplicate task context replaced")
	}
}
