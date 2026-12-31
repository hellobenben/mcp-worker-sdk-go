// Package mcpworker is the Go SDK for the MCP Gateway Worker API v1.
//
// It provides an explicit protocol Client for every worker operation and a
// Runtime that drives configuration refresh, claiming, start confirmation,
// lease renewal, cancellation, bounded shutdown, management operations and
// optional worker-side execution evidence.
package mcpworker

import (
	"encoding/json"
	"time"
)

// ProtocolVersion is the Worker API version implemented by this module.
const ProtocolVersion = "v1"

// ConfigSnapshot is a full or incremental destination configuration snapshot.
type ConfigSnapshot struct {
	Revision     int64               `json:"revision"`
	FullRequired bool                `json:"fullRequired"`
	Destinations []DestinationConfig `json:"destinations"`
}

// DestinationConfig is the latest revision of one destination's definition.
type DestinationConfig struct {
	Destination string               `json:"destination"`
	Revision    int64                `json:"revision"`
	Removed     bool                 `json:"removed"`
	Enabled     bool                 `json:"enabled"`
	Protocol    string               `json:"protocol"`
	SourceID    string               `json:"sourceId"`
	Source      SourceConfig         `json:"source"`
	Tools       []ToolMapping        `json:"tools"`
	Credentials []CredentialDelivery `json:"credentials"`
	Limits      Limits               `json:"limits"`
}

// SourceConfig describes the managed source behind a destination.
type SourceConfig struct {
	Kind      string `json:"kind"`
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	FetchURL  string `json:"fetchUrl"`
	BaseURL   string `json:"baseUrl"`
	ServerURL string `json:"serverUrl"`
}

// ToolMapping maps an exposed tool name to its upstream operation.
type ToolMapping struct {
	Name         string          `json:"name"`
	UpstreamName string          `json:"upstreamName"`
	Description  string          `json:"description"`
	InputSchema  json.RawMessage `json:"inputSchema"`
	Method       string          `json:"method"`
	Path         string          `json:"path"`
	BaseURL      string          `json:"baseUrl"`
	OperationID  string          `json:"operationId"`
	Tags         []string        `json:"tags,omitempty"`
}

// CredentialDelivery is a decrypted minimal credential delivered to an
// authorized worker. Never log it.
type CredentialDelivery struct {
	ID         string `json:"id"`
	Kind       string `json:"kind"`
	Name       string `json:"name"`
	InjectAt   string `json:"injectAt"`
	InjectKey  string `json:"injectKey"`
	ValueFrom  string `json:"valueFrom"`
	FromHeader string `json:"fromHeader"`
	Value      string `json:"value"`
}

// Limits carries per-destination upstream request limits.
type Limits struct {
	MaxBodyBytes     int `json:"maxBodyBytes"`
	RequestTimeoutMs int `json:"requestTimeoutMs"`
}

// ReadyDestination declares a loaded destination definition revision.
type ReadyDestination struct {
	Destination string `json:"destination"`
	Revision    int64  `json:"revision"`
}

// ReadyReport is the POST /ready request body.
type ReadyReport struct {
	InstanceID   string             `json:"instanceId"`
	Destinations []ReadyDestination `json:"destinations"`
}

// ReadyResponse is the POST /ready response body.
type ReadyResponse struct {
	Accepted bool     `json:"accepted"`
	Rejected []string `json:"rejected"`
}

// ClaimRequest is the POST /claim request body.
type ClaimRequest struct {
	InstanceID   string             `json:"instanceId"`
	RequestID    string             `json:"requestId"`
	FreeSlots    int                `json:"freeSlots"`
	Destinations []ReadyDestination `json:"destinations"`
	WaitMs       int64              `json:"waitMs"`
}

// ClaimResponse is the POST /claim response body.
type ClaimResponse struct {
	Items []ClaimedTask `json:"items"`
}

// TaskContext carries routing and grant context for one task.
type TaskContext struct {
	RequestContext *RequestContext   `json:"requestContext,omitempty"`
	Route          string            `json:"route"`
	GrantID        string            `json:"grantId"`
	Headers        map[string]string `json:"headers"`
}

// ToolInput is the frozen tool execution mapping for one task.
type ToolInput struct {
	Name         string `json:"name"`
	UpstreamName string `json:"upstreamName"`
	Method       string `json:"method"`
	Path         string `json:"path"`
	BaseURL      string `json:"baseUrl"`
	OperationID  string `json:"operationId"`
}

// TaskInput is the frozen task input delivered with a claim.
type TaskInput struct {
	Arguments json.RawMessage `json:"arguments"`
	Context   TaskContext     `json:"context"`
	Tool      ToolInput       `json:"tool"`
}

// ClaimedTask is a task claimed by or taken over to this instance.
type ClaimedTask struct {
	TraceContext        *TraceContext `json:"traceContext,omitempty"`
	TaskID              string        `json:"taskId"`
	Destination         string        `json:"destination"`
	Generation          int64         `json:"generation"`
	LeaseID             string        `json:"leaseId"`
	LeaseExpiresAt      time.Time     `json:"leaseExpiresAt"`
	DefinitionRevision  int64         `json:"definitionRevision"`
	QueueExpiresAt      time.Time     `json:"queueExpiresAt"`
	ExecutionDeadlineAt time.Time     `json:"executionDeadlineAt"`
	StartedAt           *time.Time    `json:"startedAt,omitempty"`
	Input               TaskInput     `json:"input"`
}

// StartRequest is the POST /start request body.
type StartRequest struct {
	InstanceID string `json:"instanceId"`
	TaskID     string `json:"taskId"`
	Generation int64  `json:"generation"`
	LeaseID    string `json:"leaseId"`
	RequestID  string `json:"requestId"`
}

// StartResponse is the POST /start response body.
type StartResponse struct {
	TaskID              string    `json:"taskId"`
	Generation          int64     `json:"generation"`
	StartedAt           time.Time `json:"startedAt"`
	ExecutionDeadlineAt time.Time `json:"executionDeadlineAt"`
	Cancelled           bool      `json:"cancelled"`
}

// HeartbeatItem is one task's lease renewal item.
type HeartbeatItem struct {
	TaskID     string `json:"taskId"`
	Generation int64  `json:"generation"`
	LeaseID    string `json:"leaseId"`
	Progress   string `json:"progress,omitempty"`
}

// HeartbeatRequest is the POST /heartbeat request body.
type HeartbeatRequest struct {
	InstanceID string          `json:"instanceId"`
	Items      []HeartbeatItem `json:"items"`
}

// HeartbeatResult is the per-item lease and cancellation decision.
type HeartbeatResult struct {
	TaskID         string     `json:"taskId"`
	OK             bool       `json:"ok"`
	Cancelled      bool       `json:"cancelled"`
	LeaseExpiresAt *time.Time `json:"leaseExpiresAt,omitempty"`
	Code           string     `json:"code,omitempty"`
}

// HeartbeatResponse is the POST /heartbeat response body.
type HeartbeatResponse struct {
	Results []HeartbeatResult `json:"results"`
}

// TakeoverEvidence describes what the taking-over worker observed.
type TakeoverEvidence struct {
	Observed   string `json:"observed"`
	WorkerID   string `json:"workerId,omitempty"`
	Generation int64  `json:"generation,omitempty"`
	Reference  string `json:"reference,omitempty"`
}

// TakeoverRequest is the POST /takeover request body.
type TakeoverRequest struct {
	InstanceID string           `json:"instanceId"`
	TaskID     string           `json:"taskId"`
	RequestID  string           `json:"requestId"`
	Evidence   TakeoverEvidence `json:"evidence"`
}

// CompleteRequest is the POST /complete request body.
type CompleteRequest struct {
	InstanceID string          `json:"instanceId"`
	TaskID     string          `json:"taskId"`
	Generation int64           `json:"generation"`
	LeaseID    string          `json:"leaseId"`
	RequestID  string          `json:"requestId"`
	Category   string          `json:"category"` // ok|error|crash|cancelled|review_required
	Output     json.RawMessage `json:"output,omitempty"`
	Message    string          `json:"message"`
}

// CompleteResponse is the POST /complete response body.
type CompleteResponse struct {
	TaskID    string `json:"taskId"`
	Confirmed bool   `json:"confirmed"`
	Released  bool   `json:"released"`
}

// OperationClaimRequest is the POST /operations/claim request body.
type OperationClaimRequest struct {
	InstanceID string `json:"instanceId"`
	RequestID  string `json:"requestId"`
	WaitMs     int64  `json:"waitMs"`
}

// Operation is a bounded management job (probe or catalog sync).
type Operation struct {
	OperationID    string               `json:"operationId"`
	Kind           string               `json:"kind"`
	SourceID       string               `json:"sourceId"`
	Destination    string               `json:"destination"`
	SourceRevision int64                `json:"sourceRevision"`
	RequestSeq     int64                `json:"requestSeq"`
	Source         SourceConfig         `json:"source"`
	Credentials    []CredentialDelivery `json:"credentials"`
}

// OperationClaimResponse is the POST /operations/claim response body.
type OperationClaimResponse struct {
	Operation *Operation `json:"operation"`
}

// OperationResult is the POST /operations/{operationId}/result request body.
type OperationResult struct {
	InstanceID string            `json:"instanceId"`
	Status     string            `json:"status"` // succeeded|failed
	Catalog    *OperationCatalog `json:"catalog,omitempty"`
	Summary    json.RawMessage   `json:"summary,omitempty"`
	Error      string            `json:"error"`
}

// OperationCatalog is the tool catalog produced by a sync operation.
type OperationCatalog struct {
	Tools []ToolMapping `json:"tools"`
}

// OperationDiff summarizes the catalog change published by the gateway.
type OperationDiff struct {
	Added    int        `json:"added"`
	Updated  int        `json:"updated"`
	Removed  int        `json:"removed"`
	SyncedAt *time.Time `json:"syncedAt,omitempty"`
}

// OperationResultResponse is the POST /operations/{operationId}/result response body.
type OperationResultResponse struct {
	OperationID string        `json:"operationId"`
	Status      string        `json:"status"`
	Diff        OperationDiff `json:"diff"`
}
