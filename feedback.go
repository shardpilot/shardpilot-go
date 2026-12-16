package shardpilot

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/shardpilot/shardpilot-go/internal/uuidv7"
)

// Feedback contains one categorical observation. Preserve the operation ID on retry.
type Feedback struct {
	OperationID    string `json:"operation_id"`
	ThemeLabel     string `json:"theme_label"`
	SentimentLabel string `json:"sentiment_label,omitempty"`
	SeverityLabel  string `json:"severity_label,omitempty"`
}

// FeedbackSender is for trusted backends. Configure the complete HTTPS endpoint
// and selection on the server. Never copy them from the player's request.
type FeedbackSender struct {
	Endpoint      string
	WorkspaceID   string
	AppID         string
	EnvironmentID string
	HTTPClient    *http.Client
}

// Send makes one request with a backend-only feedback:write API key. It returns the HTTP
// status (zero without a response). Only 201 and 200 acknowledge the item.
// A transport failure leaves the outcome unknown. Reuse the same item on retry.
func (s FeedbackSender) Send(ctx context.Context, apiKey string, item Feedback) (int, error) {
	validID := func(value, prefix string) bool {
		id, ok := strings.CutPrefix(value, prefix)
		return ok && uuidv7.IsValid(id) && strings.ToLower(id) == id
	}
	u, err := url.Parse(s.Endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || strings.ContainsAny(s.Endpoint, "?#") ||
		!validID(s.WorkspaceID, "org_") || !validID(s.AppID, "prj_") || !validID(s.EnvironmentID, "env_") ||
		!(strings.HasPrefix(apiKey, "sp_live_") || strings.HasPrefix(apiKey, "sp_test_")) || len(apiKey) <= 8 || strings.ContainsAny(apiKey, " \r\n\t") {
		return 0, ErrInvalidConfig
	}
	if !validID(item.OperationID, "") ||
		!slices.Contains([]string{"performance", "reliability", "usability", "accessibility", "content", "billing", "other"}, item.ThemeLabel) ||
		!slices.Contains([]string{"", "positive", "negative", "mixed", "neutral", "unknown"}, item.SentimentLabel) ||
		!slices.Contains([]string{"", "low", "medium", "high", "critical", "unknown"}, item.SeverityLabel) {
		return 0, errors.New("invalid feedback")
	}
	u.RawQuery = url.Values{"workspace_id": {s.WorkspaceID}, "app_id": {s.AppID}, "environment_id": {s.EnvironmentID}}.Encode()
	body, err := json.Marshal(item)
	if err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(body))
	if err != nil {
		return 0, ErrInvalidConfig
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+apiKey)
	client := http.Client{}
	if s.HTTPClient != nil {
		client = *s.HTTPClient
	}
	client.Jar = nil
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, errors.New("feedback request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return resp.StatusCode, errors.New("feedback was not acknowledged")
	}
	var ack struct {
		Created *bool `json:"created"`
		Signal  struct {
			ID            string `json:"id"`
			WorkspaceID   string `json:"workspace_id"`
			AppID         string `json:"app_id"`
			EnvironmentID string `json:"environment_id"`
			Theme         string `json:"theme_label"`
			Severity      string `json:"severity_label"`
			Sentiment     string `json:"sentiment_label"`
		} `json:"signal"`
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8193))
	if err != nil || len(raw) > 8192 || json.Unmarshal(raw, &ack) != nil || ack.Created == nil ||
		*ack.Created != (resp.StatusCode == http.StatusCreated) || ack.Signal.ID == "" ||
		ack.Signal.WorkspaceID != s.WorkspaceID || ack.Signal.AppID != s.AppID || ack.Signal.EnvironmentID != s.EnvironmentID ||
		ack.Signal.Theme != item.ThemeLabel || ack.Signal.Severity != item.SeverityLabel || ack.Signal.Sentiment != item.SentimentLabel {
		return resp.StatusCode, errors.New("invalid feedback acknowledgement")
	}
	return resp.StatusCode, nil
}
