package batuta

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

type Event struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Source      string    `json:"source,omitempty"`
	Correlation string    `json:"correlationId,omitempty"`
	OriginRunID string    `json:"originRunId,omitempty"`
	CreatedAt   time.Time `json:"createdAt"`
	Payload     Object    `json:"payload,omitempty"`
}

type EventFilter struct {
	Name        string
	Correlation string
	Source      string
	Offset      int
	Limit       int
}

type EventPage struct {
	Items  []Event `json:"items"`
	Total  int     `json:"total"`
	Offset int     `json:"offset"`
	Limit  int     `json:"limit"`
}

type EventExecution struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Version     int       `json:"version"`
	Status      string    `json:"status"`
	Correlation string    `json:"correlationId,omitempty"`
	CreatedAt   time.Time `json:"createdAt"`
	UpdatedAt   time.Time `json:"updatedAt"`
}

type EventAction struct {
	ID      string    `json:"id"`
	EventID string    `json:"eventId"`
	Handler string    `json:"handler"`
	Index   int       `json:"actionIndex"`
	Status  string    `json:"status"`
	Message string    `json:"message,omitempty"`
	RunID   string    `json:"runId,omitempty"`
	At      time.Time `json:"at"`
}

type EventDetail struct {
	Event        Event            `json:"event"`
	Runs         []EventExecution `json:"runs"`
	RunsTotal    int              `json:"runsTotal"`
	Actions      []EventAction    `json:"actions"`
	ActionsTotal int              `json:"actionsTotal"`
}

// SearchEvents returns event metadata. GetEvent returns the payload and related executions.
func (c *Client) SearchEvents(ctx context.Context, filter EventFilter) (*EventPage, error) {
	query := url.Values{"name": {filter.Name}, "correlationId": {filter.Correlation}, "source": {filter.Source}}
	if filter.Offset != 0 {
		query.Set("offset", strconv.Itoa(filter.Offset))
	}
	if filter.Limit != 0 {
		query.Set("limit", strconv.Itoa(filter.Limit))
	}
	var page *EventPage
	err := c.request(ctx, http.MethodGet, "/api/events/search?"+query.Encode(), nil, &page, nil)
	return page, err
}

func (c *Client) GetEvent(ctx context.Context, id string) (*EventDetail, error) {
	var detail *EventDetail
	err := c.request(ctx, http.MethodGet, "/api/events/"+url.PathEscape(id)+"/detail", nil, &detail, nil)
	return detail, err
}
