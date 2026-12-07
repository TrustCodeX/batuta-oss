package batuta

import (
	"context"
	"net/http"
	"net/url"
	"time"
)

type ScheduleRule struct {
	Expression string `json:"cronExpression"`
	Timezone   string `json:"zoneId,omitempty"`
}

type SchedulePreviewOptions struct {
	Cron       string         `json:"cron,omitempty"`
	Timezone   string         `json:"timezone,omitempty"`
	Rules      []ScheduleRule `json:"cronSchedules,omitempty"`
	Compatible bool           `json:"compatible,omitempty"`
	From       *time.Time     `json:"from,omitempty"`
	StartAt    *time.Time     `json:"startAt,omitempty"`
	EndAt      *time.Time     `json:"endAt,omitempty"`
	Limit      int            `json:"limit,omitempty"`
}

type SchedulePreview struct {
	From        time.Time   `json:"from"`
	Timezone    string      `json:"timezone"`
	Occurrences []time.Time `json:"occurrences"`
}

// PreviewSchedule calculates future occurrences without saving a schedule.
func (c *Client) PreviewSchedule(ctx context.Context, options SchedulePreviewOptions) (*SchedulePreview, error) {
	var preview *SchedulePreview
	err := c.request(ctx, http.MethodPost, "/api/schedules/preview", options, &preview, nil)
	return preview, err
}

// RunSchedule starts an execution for a registered schedule.
func (c *Client) RunSchedule(ctx context.Context, name, idempotencyKey string) (*Execution, error) {
	return c.createExecution(ctx, "/api/schedules/"+url.PathEscape(name)+"/run", nil, idempotencyKey)
}
