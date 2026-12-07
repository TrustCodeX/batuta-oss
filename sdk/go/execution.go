package batuta

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// Execution is the current state of a Batuta workflow execution.
type Execution struct {
	ID             string                        `json:"id"`
	TriggerEventID string                        `json:"triggerEventId,omitempty"`
	Status         string                        `json:"status"`
	Correlation    string                        `json:"correlationId,omitempty"`
	Definition     Object                        `json:"definition"`
	Input          Object                        `json:"input"`
	Output         Object                        `json:"output,omitempty"`
	CreatedAt      time.Time                     `json:"createdAt"`
	StartedAt      *time.Time                    `json:"startedAt,omitempty"`
	UpdatedAt      time.Time                     `json:"updatedAt"`
	Tasks          map[string][]ExecutionAttempt `json:"tasks"`
	Signals        []Signal                      `json:"signals,omitempty"`
}

type ExecutionAttempt struct {
	ID        string     `json:"id"`
	Ref       string     `json:"ref"`
	Type      string     `json:"type"`
	Queue     string     `json:"queue,omitempty"`
	Status    string     `json:"status"`
	Attempt   int        `json:"attempt"`
	Input     Object     `json:"input,omitempty"`
	Output    Object     `json:"output,omitempty"`
	Error     string     `json:"error,omitempty"`
	StartedAt *time.Time `json:"startedAt,omitempty"`
	EndedAt   *time.Time `json:"endedAt,omitempty"`
}

type Graph struct {
	RunID     string         `json:"runId"`
	Workflow  string         `json:"workflow"`
	Version   int            `json:"version"`
	Status    string         `json:"status"`
	UpdatedAt time.Time      `json:"updatedAt"`
	Nodes     []GraphNode    `json:"nodes"`
	Edges     []GraphEdge    `json:"edges"`
	Counts    map[string]int `json:"counts"`
}

type GraphNode struct {
	Ref       string        `json:"ref"`
	Type      string        `json:"type"`
	Queue     string        `json:"queue,omitempty"`
	Status    string        `json:"status"`
	Attempts  int           `json:"attempts"`
	TaskID    string        `json:"taskId,omitempty"`
	Worker    string        `json:"worker,omitempty"`
	Signal    string        `json:"signal,omitempty"`
	StartedAt *time.Time    `json:"startedAt,omitempty"`
	EndedAt   *time.Time    `json:"endedAt,omitempty"`
	Children  []GraphBranch `json:"children,omitempty"`
}

type GraphEdge struct {
	From string `json:"from"`
	To   string `json:"to"`
	Join string `json:"join"`
}

type GraphBranch struct {
	ID     string `json:"id"`
	Label  string `json:"label,omitempty"`
	Status string `json:"status,omitempty"`
}

type Signal struct {
	ID         string     `json:"id"`
	Name       string     `json:"name"`
	Payload    Object     `json:"payload"`
	ReceivedAt time.Time  `json:"receivedAt"`
	ReceivedBy string     `json:"receivedBy"`
	TaskID     string     `json:"taskId,omitempty"`
	TaskRef    string     `json:"taskRef,omitempty"`
	ConsumedAt *time.Time `json:"consumedAt,omitempty"`
}

func executionPath(id string) string {
	return "/api/runs/" + url.PathEscape(id)
}

func (c *Client) GetExecution(ctx context.Context, id string) (*Execution, error) {
	var run *Execution
	err := c.request(ctx, http.MethodGet, executionPath(id), nil, &run, nil)
	return run, err
}

// WorkflowConcurrency describes the admission limit shared by all versions.
type WorkflowConcurrency struct {
	Workflow string `json:"workflow"`
	Limit    int    `json:"limit"`
	Active   int    `json:"active"`
	Queued   int    `json:"queued"`
}

func (c *Client) GetWorkflowConcurrency(ctx context.Context, name string) (*WorkflowConcurrency, error) {
	var policy *WorkflowConcurrency
	err := c.request(ctx, http.MethodGet, "/api/workflows/"+url.PathEscape(name)+"/concurrency", nil, &policy, nil)
	return policy, err
}

// SetWorkflowConcurrency updates the workflow's admission limit. Zero allows unlimited runs.
func (c *Client) SetWorkflowConcurrency(ctx context.Context, name string, limit int) (*WorkflowConcurrency, error) {
	var policy *WorkflowConcurrency
	err := c.request(ctx, http.MethodPut, "/api/workflows/"+url.PathEscape(name)+"/concurrency",
		Object{"limit": limit}, &policy, nil)
	return policy, err
}

func (c *Client) GetExecutionGraph(ctx context.Context, id string) (*Graph, error) {
	var graph *Graph
	err := c.request(ctx, http.MethodGet, executionPath(id)+"/graph", nil, &graph, nil)
	return graph, err
}

// WaitExecutionChange waits up to waitSeconds for a newer snapshot.
// Use UpdatedAt as the next cursor. A nil snapshot with no error means no change.
func (c *Client) WaitExecutionChange(ctx context.Context, id string, after time.Time, waitSeconds int) (*Execution, error) {
	if waitSeconds < 0 || waitSeconds > 10 {
		return nil, errors.New("wait precisa estar entre 0 e 10 segundos")
	}
	query := url.Values{"wait": {strconv.Itoa(waitSeconds)}}
	if !after.IsZero() {
		query.Set("after", after.Format(time.RFC3339Nano))
	}
	var run *Execution
	err := c.request(ctx, http.MethodGet, executionPath(id)+"/changes?"+query.Encode(), nil, &run, nil)
	return run, err
}

// SendSignal durably delivers a named message to one execution. Reusing the same
// idempotencyKey and payload returns the signal already stored by the server.
func (c *Client) SendSignal(ctx context.Context, id, name string, payload Object, idempotencyKey string) (*Signal, error) {
	var signal *Signal
	err := c.request(ctx, http.MethodPost, executionPath(id)+"/signals",
		Object{"name": name, "payload": payload}, &signal, map[string]string{"Idempotency-Key": idempotencyKey})
	return signal, err
}

type RerunOptions struct {
	TaskID         string `json:"reRunFromTaskId,omitempty"`
	Ref            string `json:"taskReferenceName,omitempty"`
	WorkflowInput  Object `json:"workflowInput,omitempty"`
	TaskInput      Object `json:"taskInput,omitempty"`
	Correlation    string `json:"correlationId,omitempty"`
	IdempotencyKey string `json:"-"`
}

func (c *Client) RetryExecution(ctx context.Context, id, idempotencyKey string) (*Execution, error) {
	return c.createExecution(ctx, executionPath(id)+"/retry", nil, idempotencyKey)
}

func (c *Client) RestartExecution(ctx context.Context, id, idempotencyKey string) (*Execution, error) {
	return c.createExecution(ctx, executionPath(id)+"/restart", nil, idempotencyKey)
}

func (c *Client) RerunExecution(ctx context.Context, id string, options RerunOptions) (*Execution, error) {
	return c.createExecution(ctx, executionPath(id)+"/rerun", options, options.IdempotencyKey)
}

func (c *Client) createExecution(ctx context.Context, path string, body any, idempotencyKey string) (*Execution, error) {
	var run *Execution
	err := c.request(ctx, http.MethodPost, path, body, &run, map[string]string{"Idempotency-Key": idempotencyKey})
	return run, err
}
