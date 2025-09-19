package awskit

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsretry "github.com/aws/aws-sdk-go-v2/aws/retry"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	awscloudwatch "github.com/aws/aws-sdk-go-v2/service/cloudwatch"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/globocom/go-buffer/v2"
	cloudwatchkit "github.com/hokkung/awskit/cloudwatch"
	metrickit "github.com/hokkung/awskit/metric"
	"github.com/hokkung/awskit/queue"
	sqskit "github.com/hokkung/awskit/sqs"
	"go.uber.org/zap"
)

func main() {
	defer func() {
		// gracefully stopped
	}()

	ctx := context.Background()
	log := zap.New(nil)

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion(""),
		awsconfig.WithRetryer(func() aws.Retryer {
			return awsretry.NewStandard(func(so *awsretry.StandardOptions) {
				so.MaxAttempts = 3
				so.MaxBackoff = 1
			})
		}))
	if err != nil {
		panic(err)
	}

	cloudwatchClient := awscloudwatch.NewFromConfig(awsCfg)
	_ = cloudwatchkit.NewExporter(log, cloudwatchClient)
	buf := buffer.New()
	metricCollector := metrickit.NewCloudWatchCollector(metrickit.Config{}, buf)

	_ = awss3.NewFromConfig(awsCfg)
	sqsClient := awssqs.NewFromConfig(awsCfg)
	sqsService := sqskit.New(sqsClient, metricCollector, log)
	handler := NewExampleMessagehandler()
	consumer, cleanUp, err := queue.NewSqsConsumer(sqsService, &queue.Options{
		QueueName:                   "queuename",
		Handler:                     handler,
		MaxNumberOdMessages:         10,
		WaitTimeSeconds:             2,
		EnabledConcurrentProcessing: true,
		NumberOfConcurrent:          5,
		AllowAttributes:             []string{},
	})
	if err != nil {
		panic(err)
	}
	defer cleanUp()

	consumerErr := make(chan error, 1)
	go func() {
		err := consumer.Start(ctx)
		if err != nil {
			consumerErr <- err
		}
	}()

	select {
	case err := <-consumerErr:
		log.Error("unable to start consumer", zap.Error(err))
	case <-ctx.Done():
		log.Info("shutting down server")
	}
}

type ExampleMessagehandler struct{}

func NewExampleMessagehandler() *ExampleMessagehandler {
	return &ExampleMessagehandler{}
}
func (h *ExampleMessagehandler) Handle(ctx context.Context, message string) error {
	return nil
}
