// Package batuta supplies a client and worker runner for the native Batuta API.
package batuta

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const userAgent = "Batuta-Go-SDK/1.0"

type Object = map[string]any

type Task struct {
	Type            string     `json:"type"`
	ID              string     `json:"id"`
	Ref             string     `json:"ref"`
	Queue           string     `json:"queue"`
	Domain          string     `json:"domain,omitempty"`
	Attempt         int        `json:"attempt"`
	Input           Object     `json:"input"`
	Lease           string     `json:"lease"`
	LeaseUntil      *time.Time `json:"leaseUntil,omitempty"`
	Deadline        *time.Time `json:"deadline,omitempty"`
	ResponseTimeout int        `json:"responseTimeoutSeconds,omitempty"`
}

type Claim struct {
	RunID string `json:"runId"`
	Task  Task   `json:"task"`
}

type Client struct {
	base  string
	token string
	http  *http.Client
}

type APIError struct {
	Status  int
	Message string
}

func (e *APIError) Error() string { return fmt.Sprintf("Batuta HTTP %d: %s", e.Status, e.Message) }

func New(base, token string, transport *http.Client) (*Client, error) {
	base = strings.TrimRight(base, "/")
	parsed, err := url.Parse(base)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, errors.New("a URL do Batuta deve ser uma base HTTP ou HTTPS")
	}
	if token == "" {
		return nil, errors.New("token de acesso ausente")
	}
	if transport == nil {
		transport = &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	return &Client{base, token, transport}, nil
}

func (c *Client) request(ctx context.Context, method, path string, input, output any, headers map[string]string) error {
	var body io.Reader
	if input != nil {
		data, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", userAgent)
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	response, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusNoContent {
		return nil
	}
	decoder := json.NewDecoder(io.LimitReader(response.Body, 4<<20))
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		var detail struct {
			Error string `json:"error"`
		}
		if decodeErr := decoder.Decode(&detail); decodeErr != nil || detail.Error == "" {
			detail.Error = http.StatusText(response.StatusCode)
		}
		return &APIError{response.StatusCode, detail.Error}
	}
	if output != nil {
		return decoder.Decode(output)
	}
	return nil
}

func (c *Client) Poll(ctx context.Context, queue, domain, workerID string, wait time.Duration) (*Claim, error) {
	return c.poll(ctx, queue, domain, workerID, wait, false)
}
func (c *Client) poll(ctx context.Context, queue, domain, workerID string, wait time.Duration, notified bool) (*Claim, error) {
	var claim *Claim
	body := Object{"workerId": workerID, "domain": domain, "waitMs": wait.Milliseconds()}
	if notified {
		body["notified"] = true
	}
	err := c.request(ctx, http.MethodPost, "/api/worker/poll/"+url.PathEscape(queue), body, &claim, nil)
	return claim, err
}

func (c *Client) PollBatch(ctx context.Context, queue, domain, workerID string, count int, wait time.Duration) ([]Claim, error) {
	var claims []Claim
	err := c.request(ctx, http.MethodPost, "/api/worker/poll/"+url.PathEscape(queue)+"/batch",
		Object{"workerId": workerID, "domain": domain, "count": count, "waitMs": wait.Milliseconds()}, &claims, nil)
	return claims, err
}

func (c *Client) settle(ctx context.Context, task Task, operation string, details Object) error {
	payload := Object{"lease": task.Lease}
	for key, value := range details {
		payload[key] = value
	}
	return c.request(ctx, http.MethodPost, "/api/worker/tasks/"+url.PathEscape(task.ID)+"/"+operation, payload, nil, nil)
}

func (c *Client) Heartbeat(ctx context.Context, task Task) error {
	return c.settle(ctx, task, "heartbeat", nil)
}

func (c *Client) Log(ctx context.Context, task Task, message string) error {
	return c.settle(ctx, task, "logs", Object{"message": message})
}

func (c *Client) Complete(ctx context.Context, task Task, output Object) error {
	return c.settle(ctx, task, "complete", Object{"output": output})
}

func (c *Client) Fail(ctx context.Context, task Task, message string) error {
	return c.settle(ctx, task, "fail", Object{"message": message})
}

type StartOptions struct {
	Input          Object            `json:"input,omitempty"`
	Correlation    string            `json:"correlationId,omitempty"`
	Priority       int               `json:"priority,omitempty"`
	Domains        map[string]string `json:"taskToDomain,omitempty"`
	IdempotencyKey string            `json:"-"`
}

func (c *Client) Start(ctx context.Context, workflow string, version int, options StartOptions) (string, error) {
	var run struct {
		ID string `json:"id"`
	}
	err := c.request(ctx, http.MethodPost, fmt.Sprintf("/api/workflows/%s/%d/start", url.PathEscape(workflow), version),
		options, &run, map[string]string{"Idempotency-Key": options.IdempotencyKey})
	return run.ID, err
}
