package tasks

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/rsmart-06/taskforge/internal/model"
)

type HTTPTask struct {
	client *http.Client
}

func NewHTTPTask() *HTTPTask {
	return &HTTPTask{client: &http.Client{Timeout: 0}} // timeout enforced by engine context
}

func (h *HTTPTask) Type() string { return "http" }

func (h *HTTPTask) Validate(config map[string]any) []model.ValidationError {
	var errs []model.ValidationError
	if _, ok := config["url"]; !ok {
		errs = append(errs, model.ValidationError{Field: "url", Message: "url is required"})
	}
	method, _ := config["method"].(string)
	if method == "" {
		config["method"] = "GET"
	}
	return errs
}

func (h *HTTPTask) Execute(ctx context.Context, input Input) (Output, error) {
	url, _ := input.Config["url"].(string)
	method, _ := input.Config["method"].(string)
	if method == "" {
		method = "GET"
	}

	var body io.Reader
	if raw, ok := input.Config["body"]; ok && raw != nil {
		switch b := raw.(type) {
		case string:
			body = strings.NewReader(b)
		default:
			data, err := json.Marshal(b)
			if err != nil {
				return Output{}, fmt.Errorf("marshal body: %w", err)
			}
			body = bytes.NewReader(data)
		}
	}

	req, err := http.NewRequestWithContext(ctx, strings.ToUpper(method), url, body)
	if err != nil {
		return Output{}, err
	}

	if headers, ok := input.Config["headers"].(map[string]any); ok {
		for k, v := range headers {
			req.Header.Set(k, fmt.Sprint(v))
		}
	}
	if req.Header.Get("Content-Type") == "" && body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	expectStatus := 200
	if v, ok := input.Config["expectStatus"].(float64); ok {
		expectStatus = int(v)
	}
	retryOn5xx := true
	if v, ok := input.Config["retryOn5xx"].(bool); ok {
		retryOn5xx = v
	}

	resp, err := h.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return Output{}, fmt.Errorf("http request cancelled or timed out: %w", ctx.Err())
		}
		return Output{}, Retryable(err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return Output{}, err
	}

	result := map[string]any{
		"statusCode": resp.StatusCode,
		"headers":    headerMap(resp.Header),
		"body":       string(respBody),
	}

	var parsed any
	if json.Unmarshal(respBody, &parsed) == nil {
		result["json"] = parsed
	}

	if resp.StatusCode != expectStatus {
		msg := fmt.Sprintf("unexpected status %d, expected %d", resp.StatusCode, expectStatus)
		if retryOn5xx && resp.StatusCode >= 500 {
			return Output{Data: result}, Retryable(fmt.Errorf(msg))
		}
		return Output{Data: result}, fmt.Errorf(msg)
	}

	return Output{Data: result}, nil
}

func headerMap(h http.Header) map[string]any {
	m := make(map[string]any, len(h))
	for k, v := range h {
		if len(v) == 1 {
			m[k] = v[0]
		} else {
			m[k] = v
		}
	}
	return m
}

var _ Handler = (*HTTPTask)(nil)
