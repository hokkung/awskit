package sqs

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	cd "github.com/aws/aws-sdk-go-v2/service/cloudwatch/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/hokkung/awskit/metric"
	"go.uber.org/zap"
)

type Sqs struct {
	client *sqs.Client
	metric CloudWatchMetric
	logger *zap.Logger
}

func New(client *sqs.Client, metric CloudWatchMetric, logger *zap.Logger) *Sqs {
	return &Sqs{
		client: client,
		metric: metric,
		logger: logger,
	}
}

func (s *Sqs) SendMessage(ctx context.Context, input *SendMessageInput) error {
	start := time.Now().UTC()
	defer func() {
		s.stampLatency(start, "SendMessage")
	}()

	_, err := s.client.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl:               aws.String(input.QueueUrl),
		MessageBody:            aws.String(input.MessageBody),
		MessageDeduplicationId: aws.String(input.MessageDeduplicationID),
		MessageGroupId:         aws.String(input.MessageGroupID),
		MessageAttributes:      s.convertToMessageAttribues(input.MessageAttributes),
	})
	if err != nil {
		return err
	}
	return nil
}

func (s *Sqs) convertToMessageAttribues(attrs map[string]string) map[string]types.MessageAttributeValue {
	if attrs == nil {
		return nil
	}
	messageAttrs := make(map[string]types.MessageAttributeValue, len(attrs))
	for k, v := range attrs {
		messageAttrs[k] = types.MessageAttributeValue{
			DataType:    aws.String("String"),
			StringValue: &v,
		}
	}
	return messageAttrs
}

func (s *Sqs) ReceiveMessage(ctx context.Context, input *ReceiveMessageInput) ([]types.Message, error) {
	start := time.Now().UTC()
	defer func() {
		s.stampLatency(start, "ReceiveMessage")
	}()

	res, err := s.client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:              aws.String(input.QueueUrl),
		MaxNumberOfMessages:   input.MaxNumberOdMessages,
		WaitTimeSeconds:       input.WaitTimeSeconds,
		MessageAttributeNames: []string{"All"},
		MessageSystemAttributeNames: []types.MessageSystemAttributeName{
			types.MessageSystemAttributeNameAll,
		},
	})
	if err != nil {
		return nil, err
	}
	return res.Messages, nil
}

func (s *Sqs) Ack(ctx context.Context, input *DeleteMessageInput) error {
	start := time.Now().UTC()
	defer func() {
		s.stampLatency(start, "DeleteMessage")
	}()

	_, err := s.client.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(input.QueueUrl),
		ReceiptHandle: aws.String(input.ReceiptHandle),
	})
	if err != nil {
		return err
	}
	return nil
}

func (s *Sqs) stampLatency(start time.Time, operation string) {
	now := time.Now().UTC()
	if err := s.metric.Put(metric.PutMetricInput{
		MetricName: "sqs_client_duration",
		Value:      float64(now.Sub(start).Milliseconds()),
		Dimensions: []cd.Dimension{
			{
				Name:  aws.String("operation"),
				Value: aws.String(operation),
			},
		},
		Unit:      cd.StandardUnitMilliseconds,
		CreatedAt: now,
	}); err != nil {
		s.logger.Error("unable to put s3 metric", zap.Error(err))
	}
}
