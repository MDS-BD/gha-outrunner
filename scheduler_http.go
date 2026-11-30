package outrunner

import (
	"log/slog"

	"github.com/actions/scaleset"
)

// GitHubHTTPOptions configures the SDK logger and preserves its default retries.
func GitHubHTTPOptions(logger *slog.Logger) []scaleset.HTTPOption {
	return []scaleset.HTTPOption{scaleset.WithLogger(logger)}
}
