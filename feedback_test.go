package shardpilot

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestFeedbackForwarding(t *testing.T) {
	const id = "0199a0b0-0000-7000-8000-000000000081"
	const key = "sp_test_" + "sample"
	sender := FeedbackSender{WorkspaceID: "org_" + id, AppID: "prj_" + id, EnvironmentID: "env_" + id}
	item := Feedback{OperationID: id, ThemeLabel: "billing", SeverityLabel: "high"}
	var calls atomic.Int32
	sender.Endpoint = "https://example.test/feedback"
	sender.HTTPClient = &http.Client{Transport: apiDecisionForwarder(func(r *http.Request) (*http.Response, error) {
		if err := r.Context().Err(); err != nil {
			return nil, err
		}
		w := httptest.NewRecorder()
		n := calls.Add(1)
		q := r.URL.Query()
		var body map[string]string
		if r.Method != "POST" || r.URL.Path != "/feedback" || len(q) != 3 || q.Get("workspace_id") != sender.WorkspaceID ||
			q.Get("app_id") != sender.AppID || q.Get("environment_id") != sender.EnvironmentID ||
			r.Header.Get("Authorization") != "Bearer "+key || r.Header.Get("Content-Type") != "application/json" ||
			json.NewDecoder(r.Body).Decode(&body) != nil || len(body) != 3 || body["operation_id"] != id || body["theme_label"] != "billing" || body["severity_label"] != "high" {
			t.Error("unexpected forwarding request")
		}
		switch n {
		case 1, 2:
			if n == 1 {
				w.WriteHeader(201)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"created": n == 1, "signal": map[string]string{
				"id": "observation", "theme_label": item.ThemeLabel, "severity_label": item.SeverityLabel,
				"workspace_id": sender.WorkspaceID, "app_id": sender.AppID, "environment_id": sender.EnvironmentID,
			}})
		case 3:
			http.Redirect(w, r, "/unexpected", 307)
		case 5:
			w.WriteHeader(200)
			_, _ = w.Write([]byte("<html>login</html>"))
		default:
			http.Error(w, "untrusted detail", 403)
		}
		return w.Result(), nil
	})}
	for _, status := range []int{201, 200, 307, 403} {
		got, err := sender.Send(t.Context(), key, item)
		if got != status || (err == nil) != (status == 200 || status == 201) {
			t.Fatal(got, err)
		}
	}
	for _, change := range []func(*FeedbackSender, *Feedback){
		func(s *FeedbackSender, _ *Feedback) { s.Endpoint = "http://example.test" },
		func(s *FeedbackSender, _ *Feedback) { s.Endpoint += "?other=1" },
		func(s *FeedbackSender, _ *Feedback) { s.AppID = s.WorkspaceID },
		func(_ *FeedbackSender, f *Feedback) { f.OperationID = "invalid" },
		func(_ *FeedbackSender, f *Feedback) { f.ThemeLabel = "free text" },
		func(_ *FeedbackSender, f *Feedback) { f.SeverityLabel = "High" },
		func(_ *FeedbackSender, f *Feedback) { f.SentimentLabel = "1" },
	} {
		s, f := sender, item
		change(&s, &f)
		if code, err := s.Send(t.Context(), key, f); code != 0 || err == nil {
			t.Fatal("invalid request sent")
		}
	}
	if _, err := sender.Send(t.Context(), "sp_pub_test_sample", item); err == nil {
		t.Fatal("public key accepted")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := sender.Send(ctx, key, item); err != context.Canceled {
		t.Fatal(err)
	}
	if code, err := sender.Send(t.Context(), key, item); code != 200 || err == nil {
		t.Fatal("unrelated 200 acknowledged")
	}
	if calls.Load() != 5 {
		t.Fatal("extra delivery")
	}
}
