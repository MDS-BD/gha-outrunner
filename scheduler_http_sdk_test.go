package outrunner

import (
	"context"
	"encoding/base64"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/actions/scaleset"
)

func TestGitHubHTTPOptionsRetryRootAndSessionRequests(t *testing.T) {
	var registrationRequests atomic.Int32
	var apiRequests atomic.Int32
	var rootGets atomic.Int32
	var queueRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/runners/registration-token"):
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"token":"registration"}`))
		case strings.HasSuffix(r.URL.Path, "/actions/runner-registration"):
			if registrationRequests.Add(1) == 1 {
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_, _ = fmt.Fprintf(w, `{"url":%q,"token":%q}`, serverURL(r)+"/tenant/123/", testActionsToken())
		case r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/runnerscalesets/1"):
			apiRequests.Add(1)
			_, _ = w.Write([]byte(`{"id":1,"name":"runner"}`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/runnerscalesets/1/sessions"):
			_, _ = fmt.Fprintf(w, `{"sessionId":"00000000-0000-0000-0000-000000000001","messageQueueUrl":%q,"messageQueueAccessToken":"queue-token"}`, serverURL(r)+"/queue")
		case r.URL.Path == "/queue":
			if queueRequests.Add(1) == 1 {
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			w.WriteHeader(http.StatusAccepted)
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/runnerscalesets"):
			apiRequests.Add(1)
			if rootGets.Add(1) == 1 {
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			_, _ = w.Write([]byte(`{"count":0,"value":[]}`))
		default:
			http.Error(w, "unexpected request", http.StatusNotFound)
		}
	}))
	defer server.Close()

	retry := scaleset.DefaultRetryConfig()
	retry.WaitMin = time.Millisecond
	retry.WaitMax = time.Millisecond
	client, err := scaleset.NewClientWithPersonalAccessToken(scaleset.NewClientWithPersonalAccessTokenConfig{
		GitHubConfigURL:     server.URL + "/org",
		PersonalAccessToken: "pat",
	}, scaleset.WithRetry(retry), scaleset.WithLogger(slog.New(slog.DiscardHandler)))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := client.GetRunnerScaleSet(ctx, 1, "runner"); err != nil {
		t.Fatalf("root GET: %v", err)
	}
	if _, err := client.UpdateRunnerScaleSet(ctx, 1, &scaleset.RunnerScaleSet{ID: 1, Name: "runner"}); err != nil {
		t.Fatalf("root PATCH: %v", err)
	}
	if got := apiRequests.Load(); got != 3 {
		t.Fatalf("root API request count = %d, want 3 including retried GET", got)
	}
	if got := registrationRequests.Load(); got != 2 {
		t.Fatalf("admin registration requests = %d, want 2 after 403 retry", got)
	}
	session, err := client.MessageSessionClient(ctx, 1, "runner", GitHubHTTPOptions(slog.New(slog.DiscardHandler))...)
	if err != nil {
		t.Fatalf("create message session: %v", err)
	}
	defer func() { _ = session.Close(context.Background()) }()
	if _, err := session.GetMessage(ctx, 0, 1); err != nil {
		t.Fatalf("session GET: %v", err)
	}
	if got := queueRequests.Load(); got != 2 {
		t.Fatalf("session requests = %d, want 2 including retry", got)
	}
}

func TestGitHubHTTPOptionsKeepOrdinaryRootStatusFromAdminRetryPolicy(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/runners/registration-token"):
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"token":"registration"}`))
		case strings.HasSuffix(r.URL.Path, "/actions/runner-registration"):
			_, _ = fmt.Fprintf(w, `{"url":%q,"token":%q}`, serverURL(r)+"/tenant/123/", testActionsToken())
		case strings.HasSuffix(r.URL.Path, "/runnerscalesets"):
			requests.Add(1)
			w.WriteHeader(http.StatusUnauthorized)
		default:
			http.Error(w, "unexpected request", http.StatusNotFound)
		}
	}))
	defer server.Close()
	client, err := scaleset.NewClientWithPersonalAccessToken(scaleset.NewClientWithPersonalAccessTokenConfig{
		GitHubConfigURL: server.URL + "/org", PersonalAccessToken: "pat",
	}, GitHubHTTPOptions(slog.New(slog.DiscardHandler))...)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.GetRunnerScaleSet(context.Background(), 1, "runner"); err == nil {
		t.Fatal("GetRunnerScaleSet returned nil error for 401")
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("ordinary root 401 attempts = %d, want 1", got)
	}
}

func TestGitHubHTTPOptionsKeepSessionRetriesSeparateFromAdminRetries(t *testing.T) {
	var queueRequests, refreshRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/runners/registration-token"):
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"token":"registration"}`))
		case strings.HasSuffix(r.URL.Path, "/actions/runner-registration"):
			_, _ = fmt.Fprintf(w, `{"url":%q,"token":%q}`, serverURL(r)+"/tenant/123/", testActionsToken())
		case strings.Contains(r.URL.Path, "/runnerscalesets/1/sessions"):
			if r.Method == http.MethodDelete {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			if r.Method == http.MethodPatch {
				refreshRequests.Add(1)
			}
			_, _ = fmt.Fprintf(w, `{"sessionId":"00000000-0000-0000-0000-000000000001","messageQueueUrl":%q,"messageQueueAccessToken":"queue-token"}`, serverURL(r)+"/queue")
		case r.URL.Path == "/queue":
			if queueRequests.Add(1) == 1 {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.WriteHeader(http.StatusAccepted)
		default:
			http.Error(w, "unexpected request", http.StatusNotFound)
		}
	}))
	defer server.Close()
	client, err := scaleset.NewClientWithPersonalAccessToken(scaleset.NewClientWithPersonalAccessTokenConfig{
		GitHubConfigURL: server.URL + "/org", PersonalAccessToken: "pat",
	}, GitHubHTTPOptions(slog.New(slog.DiscardHandler))...)
	if err != nil {
		t.Fatal(err)
	}
	session, err := client.MessageSessionClient(context.Background(), 1, "runner", GitHubHTTPOptions(slog.New(slog.DiscardHandler))...)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = session.Close(context.Background()) }()
	if _, err := session.GetMessage(context.Background(), 0, 1); err != nil {
		t.Fatalf("GetMessage after token refresh: %v", err)
	}
	if got := queueRequests.Load(); got != 2 {
		t.Fatalf("queue requests = %d, want 2", got)
	}
	if got := refreshRequests.Load(); got != 1 {
		t.Fatalf("session refresh requests = %d, want 1", got)
	}
}

func serverURL(r *http.Request) string {
	return "http://" + r.Host
}

func testActionsToken() string {
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none"}`))
	claims := fmt.Sprintf(`{"exp":%d}`, time.Now().Add(10*time.Minute).Unix())
	payload := base64.RawURLEncoding.EncodeToString([]byte(claims))
	return header + "." + payload + ".eA"
}
