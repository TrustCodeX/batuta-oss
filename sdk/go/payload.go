package batuta

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
)

type PayloadRef struct {
	ID    string `json:"$payload"`
	Bytes int    `json:"bytes,omitempty"`
}

// UploadPayload stores JSON and returns a reference that can be included in
// workflow input or task output. Pass nil for an administrative upload.
func (c *Client) UploadPayload(ctx context.Context, task *Task, body io.Reader) (PayloadRef, error) {
	path := "/api/payloads"
	if task != nil {
		path = "/api/worker/tasks/" + url.PathEscape(task.ID) + "/payloads"
	}
	response, err := c.payloadRequest(ctx, http.MethodPost, path, task, body)
	if err != nil {
		return PayloadRef{}, err
	}
	defer response.Body.Close()
	var ref PayloadRef
	if err = json.NewDecoder(io.LimitReader(response.Body, 16<<10)).Decode(&ref); err != nil {
		return PayloadRef{}, err
	}
	return ref, nil
}

// DownloadPayload returns raw JSON. The caller closes the reader. A worker
// must provide the task containing the reference in its input and hold its lease.
func (c *Client) DownloadPayload(ctx context.Context, task *Task, id string) (io.ReadCloser, error) {
	escaped := url.PathEscape(id)
	path := "/api/payloads/" + escaped
	if task != nil {
		path = "/api/worker/tasks/" + url.PathEscape(task.ID) + "/payload/" + escaped
	}
	response, err := c.payloadRequest(ctx, http.MethodGet, path, task, nil)
	if err != nil {
		return nil, err
	}
	return response.Body, nil
}

func (c *Client) payloadRequest(ctx context.Context, method, path string, task *Task, body io.Reader) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	request.Header.Set("Accept", "application/json")
	request.Header.Set("User-Agent", userAgent)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if task != nil {
		request.Header.Set("X-Batuta-Lease", task.Lease)
	}
	response, err := c.http.Do(request)
	if err != nil {
		return nil, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		defer response.Body.Close()
		var detail struct {
			Error string `json:"error"`
		}
		if err = json.NewDecoder(io.LimitReader(response.Body, 16<<10)).Decode(&detail); err != nil || detail.Error == "" {
			detail.Error = http.StatusText(response.StatusCode)
		}
		return nil, &APIError{response.StatusCode, detail.Error}
	}
	return response, nil
}
