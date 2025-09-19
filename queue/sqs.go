package queue

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/hokkung/awskit/log"
	sqskit "github.com/hokkung/awskit/sqs"
	"go.uber.org/zap"
)

type Queue interface {
	ReceiveMessage(ctx context.Context, input *sqskit.ReceiveMessageInput) ([]types.Message, error)
	Ack(ctx context.Context, input *sqskit.DeleteMessageInput) error
}

type Options struct {
	QueueName                   string
	Handler                     MessageHandler
	MaxNumberOdMessages         int32
	WaitTimeSeconds             int32
	EnabledConcurrentProcessing bool
	NumberOfConcurrent          int8
	AllowAttributes             []string
}

type SqsConsumer struct {
	client Queue
	opt    *Options

	wg         sync.WaitGroup
	cancelFunc *context.CancelFunc
}

func NewSqsConsumer(client Queue, opt *Options) (*SqsConsumer, func(), error) {
	consumer := &SqsConsumer{
		client: client,
		opt:    opt,
	}
	cleanUp := func() {
		err := consumer.Stop()
		if err != nil {
			// do stm
		}
	}
	return consumer, cleanUp, nil
}

func (s *SqsConsumer) Start(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	s.cancelFunc = &cancel

	errCh := make(chan error, 1)
	s.wg.Add(1)

	go func() {
		defer s.wg.Done()
		defer close(errCh)

		for {
			if ctx.Err() != nil {
				return
			}
			messages, err := s.client.ReceiveMessage(ctx, &sqskit.ReceiveMessageInput{
				QueueUrl:            s.opt.QueueName,
				MaxNumberOdMessages: s.opt.MaxNumberOdMessages,
				WaitTimeSeconds:     s.opt.WaitTimeSeconds,
			})
			if err != nil && !errors.Is(context.Canceled, err) {
				errCh <- err
				return
			}
			if len(messages) == 0 {
				continue
			}
			start := time.Now()
			if s.opt.EnabledConcurrentProcessing {
				s.processConcurrently(ctx, messages)
			} else {
				s.processSequentially(ctx, messages)
			}
			log.Logger.Info("finished processing message", zap.String("queue_name", s.opt.QueueName), zap.Duration("latency", time.Since(start)))
		}
	}()

	select {
	case <-ctx.Done():
		// context has been canceled
		return nil
	case err := <-errCh:
		// err while processing
		return err
	}
}

func (s *SqsConsumer) handleMessage(ctx context.Context, message types.Message) error {
	subCtx := s.getContextWithLog(ctx, message)
	err := s.opt.Handler.Handle(subCtx, *message.Body)
	if err != nil && !errors.Is(context.Canceled, err) {
		return err
	}
	err = s.client.Ack(subCtx, &sqskit.DeleteMessageInput{
		QueueUrl:      s.opt.QueueName,
		ReceiptHandle: *message.ReceiptHandle,
	})
	if err != nil && !errors.Is(context.Canceled, err) {
		return err
	}
	return nil
}

func (s *SqsConsumer) getContextWithLog(ctx context.Context, message types.Message) context.Context {
	if s.opt.AllowAttributes == nil {
		return log.WithLogger(ctx, log.Logger.With(zap.String("queue_name", s.opt.QueueName)))
	}

	lg := log.Logger.With(zap.String("queue_name", s.opt.QueueName))
	for _, attr := range s.opt.AllowAttributes {
		if v, ok := message.Attributes[attr]; ok {
			lg = lg.With(zap.String(attr, v))
		}
	}

	return log.WithLogger(ctx, lg)
}

func (s *SqsConsumer) Stop() error {
	if s.cancelFunc != nil {
		(*s.cancelFunc)()
		s.cancelFunc = nil
	}
	s.wg.Wait()

	log.Logger.Info("stopped gracefully", zap.String("queue_name", s.opt.QueueName))
	return nil
}

func (s *SqsConsumer) processConcurrently(ctx context.Context, messages []types.Message) {
	var wg sync.WaitGroup
	sem := make(chan struct{}, s.opt.NumberOfConcurrent)

	for _, message := range messages {
		select {
		case <-ctx.Done():
			log.Logger.Info("context canceled")
			return
		default:
		}

		wg.Add(1)
		sem <- struct{}{}

		go func(message types.Message) {
			defer wg.Done()
			defer func() {
				<-sem
			}()
			if err := s.handleMessage(ctx, message); err != nil {
				log.Logger.Error("unable to handle messages", zap.Error(err))
			}
		}(message)
	}
	wg.Wait()
}

func (s *SqsConsumer) processSequentially(ctx context.Context, messages []types.Message) {
	for _, message := range messages {
		if ctx.Err() != nil {
			log.Logger.Info("context canceled")
			return
		}
		if err := s.handleMessage(ctx, message); err != nil {
			log.Logger.Error("unable to handle single message", zap.Error(err))
		}
	}
}
