package log

import (
	"context"

	"go.uber.org/zap"
)

var Logger *zap.Logger

type contextKey string

const loggerKey contextKey = "logger"

func WithLogger(ctx context.Context, l *zap.Logger) context.Context {
	return context.WithValue(ctx, loggerKey, l)
}
func Context(ctx context.Context) *zap.Logger {
	l, ok := ctx.Value(loggerKey).(*zap.Logger)
	if !ok {
		return Logger
	}
	return l
}
