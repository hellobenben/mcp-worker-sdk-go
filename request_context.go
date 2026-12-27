package mcpworker

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
)

// RequestContext is the immutable identity of a generation request. It is
// never merged into tool arguments or forwarded as business headers.
type RequestContext struct {
	UserID          string `json:"userId"`
	BudgetID        string `json:"budgetId"`
	RootRequestID   string `json:"rootRequestId"`
	ArtifactContext string `json:"artifactContext"`
}

func canonicalUUID(v string) bool {
	if len(v) != 36 || v == "00000000-0000-0000-0000-000000000000" {
		return false
	}
	for i := 0; i < len(v); i++ {
		switch i {
		case 8, 13, 18, 23:
			if v[i] != '-' {
				return false
			}
		default:
			if !(v[i] >= '0' && v[i] <= '9' || v[i] >= 'a' && v[i] <= 'f') {
				return false
			}
		}
	}
	return true
}

// encoding/json otherwise accepts duplicate and case-insensitive field names.
func decodeFields(raw []byte, dst map[string]any) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	if start, err := d.Token(); err != nil || start != json.Delim('{') {
		return errors.New("invalid task context")
	}
	for d.More() {
		key, err := d.Token()
		name, ok := key.(string)
		if err != nil || !ok || dst[name] == nil || d.Decode(dst[name]) != nil {
			return errors.New("invalid task context member")
		}
		delete(dst, name)
	}
	_, err := d.Token()
	return err
}
func (rc *RequestContext) UnmarshalJSON(raw []byte) error {
	var v RequestContext
	if decodeFields(raw, map[string]any{"userId": &v.UserID, "budgetId": &v.BudgetID, "rootRequestId": &v.RootRequestID, "artifactContext": &v.ArtifactContext}) != nil || strings.TrimSpace(v.UserID) == "" || !canonicalUUID(v.BudgetID) || !canonicalUUID(v.RootRequestID) || !canonicalUUID(v.ArtifactContext) || v.BudgetID == v.RootRequestID {
		return errors.New("invalid generation request context")
	}
	*rc = v
	return nil
}

func (c *TaskContext) UnmarshalJSON(raw []byte) error {
	var v TaskContext
	var rc json.RawMessage
	if err := decodeFields(raw, map[string]any{"route": &v.Route, "grantId": &v.GrantID, "headers": &v.Headers, "requestContext": &rc}); err != nil {
		return err
	}
	if rc != nil {
		v.RequestContext = new(RequestContext)
		if err := json.Unmarshal(rc, v.RequestContext); err != nil {
			return err
		}
	}
	*c = v
	return nil
}

// UnmarshalJSON validates the envelope before decoding the context. Arguments
// stay opaque even if a tool uses keys that resemble protocol fields.
func (i *TaskInput) UnmarshalJSON(raw []byte) error {
	var v TaskInput
	if err := decodeFields(raw, map[string]any{"arguments": &v.Arguments, "tool": &v.Tool, "context": &v.Context}); err != nil {
		return err
	}
	*i = v
	return nil
}

func (t ClaimedTask) validContext(protocol string) bool {
	const delivery = "@delivery"
	c, tool := t.Input.Context, t.Input.Tool
	if tool.Name == delivery || tool.UpstreamName == delivery || c.Route == delivery || c.GrantID == delivery {
		return protocol == "generation" && tool.Name == delivery && tool.UpstreamName == delivery && c.Route == delivery && c.GrantID == delivery && c.RequestContext == nil && len(c.Headers) == 0
	}
	return (protocol == "generation") == (c.RequestContext != nil)
}
