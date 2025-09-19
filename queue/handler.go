package queue

import "context"

type MessageHandler interface {
	Handle(ctx context.Context, message string) error
}
