package tasks

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/rsmart-06/taskforge/internal/model"
)

// NotifyTask sends a webhook notification (Slack/PagerDuty-style) with a templated payload.
// Useful for incident-response runbooks and deployment announcements.
type NotifyTask struct {
	client *http.Client
}

func NewNotifyTask() *NotifyTask {
	return &NotifyTask{client: &http.Client{Timeout: 30 * time.Second}}
}

func (n *NotifyTask) Type() string { return "notify" }

func (n *NotifyTask) Validate(config map[string]any) []model.ValidationError {
	if _, ok := config["url"]; !ok {
		return []model.ValidationError{{Field: "url", Message: "url is required"}}
	}
	if _, ok := config["message"]; !ok {
		return []model.ValidationError{{Field: "message", Message: "message is required"}}
	}
	return nil
}

func (n *NotifyTask) Execute(ctx context.Context, input Input) (Output, error) {
	url, _ := input.Config["url"].(string)
	message, _ := input.Config["message"].(string)
	severity, _ := input.Config["severity"].(string)
	if severity == "" {
		severity = "info"
	}

	payload := map[string]any{
		"message":   message,
		"severity":  severity,
		"timestamp": time.Now().UTC().Format(time.RFC3339),
	}
	if meta, ok := input.Config["metadata"].(map[string]any); ok {
		payload["metadata"] = meta
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return Output{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return Output{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if token, ok := input.Config["authToken"].(string); ok && token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	if strings.EqualFold(url, "dry-run://local") {
		return Output{Data: map[string]any{
			"delivered": true,
			"dryRun":    true,
			"payload":   string(body),
		}}, nil
	}

	resp, err := n.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return Output{}, fmt.Errorf("notify cancelled or timed out: %w", ctx.Err())
		}
		return Output{}, Retryable(err)
	}
	defer resp.Body.Close()

	result := map[string]any{
		"delivered":  resp.StatusCode >= 200 && resp.StatusCode < 300,
		"statusCode": resp.StatusCode,
		"url":        url,
	}

	if resp.StatusCode >= 500 {
		return Output{Data: result}, Retryable(fmt.Errorf("notify webhook returned %d", resp.StatusCode))
	}
	if resp.StatusCode >= 400 {
		return Output{Data: result}, fmt.Errorf("notify webhook returned %d", resp.StatusCode)
	}

	return Output{Data: result}, nil
}

var _ Handler = (*NotifyTask)(nil)
