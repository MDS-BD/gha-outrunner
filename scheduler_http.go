package outrunner

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/actions/scaleset"
	"github.com/hashicorp/go-retryablehttp"
)

// newGitHubRetryableHTTPClient routes retry logs through slog without letting
// the SDK's one-off admin-connection retry policy leak into later requests.
func newGitHubRetryableHTTPClient(logger *slog.Logger) *retryablehttp.Client {
	client := retryablehttp.NewClient()
	client.Logger = logger
	client.RequestLogHook = func(_ retryablehttp.Logger, request *http.Request, _ int) {
		if !strings.HasSuffix(request.URL.Path, "/actions/runner-registration") {
			client.CheckRetry = retryablehttp.DefaultRetryPolicy
			client.ErrorHandler = nil
		}
	}
	return client
}

// GitHubHTTPOptions configures SDK and retryable HTTP logs with a fresh client.
func GitHubHTTPOptions(logger *slog.Logger) []scaleset.HTTPOption {
	return []scaleset.HTTPOption{
		scaleset.WithLogger(logger),
		scaleset.WithRetryableHTTPClint(newGitHubRetryableHTTPClient(logger)),
	}
}

type stalePollLog struct {
	mu    sync.Mutex
	stale map[*url.Error]struct{}
}

func (l *stalePollLog) mark(err error) {
	urlErr, ok := err.(*url.Error)
	if !ok {
		return
	}
	l.mu.Lock()
	l.stale[urlErr] = struct{}{}
	l.mu.Unlock()
}

type stalePollHandler struct {
	slog.Handler
	log *stalePollLog
}

func (h *stalePollHandler) Handle(ctx context.Context, record slog.Record) error {
	record.Attrs(func(attr slog.Attr) bool {
		if attr.Key == "error" {
			if requestErr, ok := attr.Value.Any().(*url.Error); ok {
				h.log.mu.Lock()
				_, intentional := h.log.stale[requestErr]
				delete(h.log.stale, requestErr)
				h.log.mu.Unlock()
				if intentional {
					record.Level = slog.LevelDebug
				}
			}
		}
		return true
	})
	if !h.Handler.Enabled(ctx, record.Level) {
		return nil
	}
	return h.Handler.Handle(ctx, record)
}

func (h *stalePollHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &stalePollHandler{Handler: h.Handler.WithAttrs(attrs), log: h.log}
}

func (h *stalePollHandler) WithGroup(name string) slog.Handler {
	return &stalePollHandler{Handler: h.Handler.WithGroup(name), log: h.log}
}

func newGroupedPollRetryClient(logger *slog.Logger) *retryablehttp.Client {
	logBridge := &stalePollLog{stale: make(map[*url.Error]struct{})}
	retryClient := retryablehttp.NewClient()
	retryClient.Logger = slog.New(&stalePollHandler{Handler: logger.Handler(), log: logBridge})
	defaultCheckRetry := retryClient.CheckRetry
	retryClient.CheckRetry = func(ctx context.Context, resp *http.Response, err error) (bool, error) {
		if isStaleGroupPoll(ctx) && (errors.Is(err, context.Canceled) || errors.Is(err, errStaleGroupPoll)) {
			logBridge.mark(err)
		}
		return defaultCheckRetry(ctx, resp, err)
	}
	return retryClient
}

// GroupedPollHTTPOption classifies only stale offer cancellations as debug HTTP logs.
func GroupedPollHTTPOption(logger *slog.Logger) []scaleset.HTTPOption {
	client := newGroupedPollRetryClient(logger)
	return []scaleset.HTTPOption{
		scaleset.WithRetryableHTTPClint(client),
		scaleset.WithLogger(client.Logger.(*slog.Logger)),
	}
}
