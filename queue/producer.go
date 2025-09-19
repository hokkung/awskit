package queue

import (
	"context"

	sqskit "github.com/hokkung/awskit/sqs"
)

type Producer interface {
	SendMessage(ctx context.Context, input *sqskit.SendMessageInput) error
}
