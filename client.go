package mcpworker

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	workerAPIPrefix  = "/internal/v1/worker"
	maxResponseBytes = 8 << 20 // 8 MiB response cap
	defaultTimeout   = 15 * time.Second
)

// Config configures a Client. BaseURL, Token and InstanceID are required.
type Config struct {
	BaseURL        string           // Gateway runtime base URL, e.g. https://gateway.example.test
	Token          string           // worker runtime bearer token
	InstanceID     string           // process instance id
	HTTPClient     *http.Client     // optional; default no-redirect client with timeout
	Now            func() time.Time // optional; default time.Now
	RequestTimeout time.Duration    // optional; default 15s
	UserAgent      string           // optional
}

// Client is an explicit, non-retrying client for the Worker API v1. Every
// operation maps to exactly one HTTP request. Callers that retry must reuse the
// request id and request content of the original attempt.
type Client struct {
	baseURL        string
	token          string
	instanceID     string
	httpClient     *http.Client
	now            func() time.Time
	requestTimeout time.Duration
	userAgent      string
}

// NewClient validates cfg and builds a Client. Redirects are never followed,
// even when a custom HTTPClient is supplied.
func NewClient(cfg Config) (*Client, error) {
	if cfg.BaseURL == "" {
		return nil, errors.New("mcpworker: BaseURL is required")
	}
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, errors.New("mcpworker: BaseURL must be an absolute http or https URL")
	}
	if cfg.Token == "" {
		return nil, errors.New("mcpworker: Token is required")
	}
	if cfg.InstanceID == "" {
		return nil, errors.New("mcpworker: InstanceID is required")
	}
	timeout := cfg.RequestTimeout
	if timeout < 0 {
		return nil, errors.New("mcpworker: RequestTimeout must not be negative")
	}
	if timeout == 0 {
		timeout = defaultTimeout
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	userAgent := cfg.UserAgent
	if userAgent == "" {
		userAgent = "mcp-worker-sdk-go/" + ProtocolVersion
	}
	var hc *http.Client
	if cfg.HTTPClient != nil {
		clone := *cfg.HTTPClient
		hc = &clone
	} else {
		hc = &http.Client{}
	}
	// The contract forbids following redirects. Per-request deadlines are
	// derived from RequestTimeout (plus the long-poll wait where applicable),
	// so the shared client itself keeps the caller's timeout untouched.
	hc.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &Client{
		baseURL:        strings.TrimRight(cfg.BaseURL, "/"),
		token:          cfg.Token,
		instanceID:     cfg.InstanceID,
		httpClient:     hc,
		now:            now,
		requestTimeout: timeout,
		userAgent:      userAgent,
	}, nil
}

// FetchConfig fetches the full configuration snapshot when since is 0, or the
// destinations changed after since otherwise.
func (c *Client) FetchConfig(ctx context.Context, since int64) (ConfigSnapshot, error) {
	var out ConfigSnapshot
	var query url.Values
	if since > 0 {
		query = url.Values{"since": []string{strconv.FormatInt(since, 10)}}
	}
	err := c.do(ctx, http.MethodGet, "/config", query, nil, &out, newRequestID("config"), 0)
	return out, err
}

// ReportReady declares the destination revisions loaded by this instance.
func (c *Client) ReportReady(ctx context.Context, report ReadyReport) (ReadyResponse, error) {
	var out ReadyResponse
	err := c.do(ctx, http.MethodPost, "/ready", nil, report, &out, newRequestID("ready"), 0)
	return out, err
}

// Claim claims up to FreeSlots tasks for the ready destinations. WaitMs is a
// bounded long poll.
func (c *Client) Claim(ctx context.Context, req ClaimRequest) (ClaimResponse, error) {
	var out ClaimResponse
	req.RequestID = requestIDOrNew(req.RequestID, "claim")
	wait := time.Duration(maxInt64(req.WaitMs, 0)) * time.Millisecond
	if err := c.do(ctx, http.MethodPost, "/claim", nil, req, &out, req.RequestID, wait); err != nil {
		return ClaimResponse{}, err
	}
	return out, nil
}

// Start confirms that the worker is about to execute a claimed task. Only a
// successful Start permits upstream side effects.
func (c *Client) Start(ctx context.Context, req StartRequest) (StartResponse, error) {
	var out StartResponse
	req.RequestID = requestIDOrNew(req.RequestID, "start")
	err := c.do(ctx, http.MethodPost, "/start", nil, req, &out, req.RequestID, 0)
	return out, err
}

// Heartbeat renews leases for a batch of tasks and learns about cancellation.
func (c *Client) Heartbeat(ctx context.Context, req HeartbeatRequest) (HeartbeatResponse, error) {
	var out HeartbeatResponse
	err := c.do(ctx, http.MethodPost, "/heartbeat", nil, req, &out, newRequestID("heartbeat"), 0)
	return out, err
}

// Takeover takes over a recovering or lease-expired task under a new generation.
func (c *Client) Takeover(ctx context.Context, req TakeoverRequest) (ClaimedTask, error) {
	var out ClaimedTask
	req.RequestID = requestIDOrNew(req.RequestID, "takeover")
	if err := c.do(ctx, http.MethodPost, "/takeover", nil, req, &out, req.RequestID, 0); err != nil {
		return ClaimedTask{}, err
	}
	return out, nil
}

// Complete submits the execution outcome of a started task. Retrying the same
// request id and content is idempotent.
func (c *Client) Complete(ctx context.Context, req CompleteRequest) (CompleteResponse, error) {
	var out CompleteResponse
	req.RequestID = requestIDOrNew(req.RequestID, "complete")
	err := c.do(ctx, http.MethodPost, "/complete", nil, req, &out, req.RequestID, 0)
	return out, err
}

// ClaimOperation claims one bounded management operation (probe or sync).
func (c *Client) ClaimOperation(ctx context.Context, req OperationClaimRequest) (OperationClaimResponse, error) {
	var out OperationClaimResponse
	req.RequestID = requestIDOrNew(req.RequestID, "op")
	wait := time.Duration(maxInt64(req.WaitMs, 0)) * time.Millisecond
	err := c.do(ctx, http.MethodPost, "/operations/claim", nil, req, &out, req.RequestID, wait)
	return out, err
}

// CompleteOperation submits the result of a management operation.
func (c *Client) CompleteOperation(ctx context.Context, operationID string, result OperationResult) (OperationResultResponse, error) {
	var out OperationResultResponse
	path := "/operations/" + url.PathEscape(operationID) + "/result"
	err := c.do(ctx, http.MethodPost, path, nil, result, &out, newRequestID("opresult"), 0)
	return out, err
}

// Registration is the full business catalog for one destination.
type Registration struct {
	Generation int64         `json:"generation"`
	Tools      []CatalogTool `json:"tools"`
}
type CatalogTool struct {
	Name        string          `json:"name"`
	Handler     string          `json:"handler"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"inputSchema"`
}

// Register sends only the destination registration token to the Admin API.
func (c *Client) Register(ctx context.Context, destination, token string, body Registration) error {
	if destination == "" || destination == "." || destination == ".." || url.PathEscape(destination) != destination || token == "" || token == c.token || body.Generation < 1 || body.Tools == nil {
		return errors.New("invalid registration scope")
	}
	return c.send(ctx, http.MethodPut, "/admin/registrations/"+destination, token, nil, body, nil, newRequestID("register"), 0)
}

// do performs one bounded HTTP request and decodes the JSON response.
func (c *Client) do(ctx context.Context, method, path string, query url.Values, body any, out any, requestID string, extraWait time.Duration) error {
	return c.send(ctx, method, workerAPIPrefix+path, c.token, query, body, out, requestID, extraWait)
}
func (c *Client) send(ctx context.Context, method, path, token string, query url.Values, body, out any, requestID string, extraWait time.Duration) error {
	timeout := c.requestTimeout + extraWait
	reqCtx, cancel := context.WithDeadline(ctx, c.now().Add(timeout))
	defer cancel()

	var reader io.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			return &Error{Code: "invalid_request", Message: "failed to encode request body", RequestID: requestID}
		}
		reader = bytes.NewReader(payload)
	}
	target := c.baseURL + path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(reqCtx, method, target, reader)
	if err != nil {
		return &Error{Status: 0, Code: "transport", Message: "failed to build request", RequestID: requestID}
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Request-ID", requestID)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", c.userAgent)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if reqCtx.Err() != nil {
			return &Error{Status: 0, Code: "timeout", Message: "request timed out", RequestID: requestID}
		}
		return &Error{Status: 0, Code: "transport", Message: err.Error(), RequestID: requestID}
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if reqCtx.Err() != nil {
			return &Error{Status: 0, Code: "timeout", Message: "request timed out", RequestID: requestID}
		}
		return &Error{Status: 0, Code: "transport", Message: "failed to read response", RequestID: requestID}
	}
	if len(data) > maxResponseBytes {
		return &Error{
			Status:    resp.StatusCode,
			Code:      "response_too_large",
			Message:   fmt.Sprintf("response body exceeds %d bytes", maxResponseBytes),
			RequestID: requestID,
		}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return parseError(resp.StatusCode, data, requestID)
	}
	if out != nil {
		if err := json.Unmarshal(data, out); err != nil {
			return &Error{
				Status:    resp.StatusCode,
				Code:      "invalid_response",
				Message:   "response body is not valid JSON for this operation",
				RequestID: requestID,
			}
		}
	}
	return nil
}

func requestIDOrNew(id, prefix string) string {
	if id != "" {
		return id
	}
	return newRequestID(prefix)
}

// newRequestID returns a random request id with the given operation prefix.
func newRequestID(prefix string) string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return prefix + "-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	return prefix + "-" + hex.EncodeToString(b[:])
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
