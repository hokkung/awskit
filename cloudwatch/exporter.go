package cloudwatch

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch/types"
	"go.uber.org/zap"
)

type Exporter struct {
	logger *zap.Logger
	client *cloudwatch.Client
}

func NewExporter(logger *zap.Logger, client *cloudwatch.Client) *Exporter {
	return &Exporter{
		logger: logger,
		client: client,
	}
}

func (e *Exporter) Write(items []interface{}) {
	if len(items) == 0 {
		return
	}

	start := time.Now()
	var metrics []types.MetricDatum
	for _, item := range items {
		data := item.(PutMetricInput)
		metrics = append(metrics, types.MetricDatum{
			MetricName: aws.String(data.MetricName),
			Value:      aws.Float64(data.Value),
			Unit:       data.Unit,
			Dimensions: data.Dimensions,
			Timestamp:  aws.Time(data.CreatedAt),
		})
	}

	_, err := e.client.PutMetricData(context.Background(), &cloudwatch.PutMetricDataInput{
		Namespace:  aws.String(""), // put in config
		MetricData: metrics,
	})
	if err != nil {
		e.logger.Error("unable to put data", zap.Error(err))
	}

	e.logger.Info("exported metric", zap.Duration("latency", time.Since(start)))
}
