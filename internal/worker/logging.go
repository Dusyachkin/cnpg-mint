package worker

import (
	"io"
	"log/slog"
)

// NewStdoutLogger constructs a JSON slog.Logger writing sanitized verification
// lifecycle events to w (typically os.Stdout). Never log row values, credentials,
// or PostgreSQL DETAIL strings.
func NewStdoutLogger(w io.Writer) *slog.Logger {
	if w == nil {
		return slog.New(slog.DiscardHandler)
	}
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
}

func (r *Runner) logger() *slog.Logger {
	if r.Logger != nil {
		return r.Logger
	}
	return slog.New(slog.DiscardHandler)
}
