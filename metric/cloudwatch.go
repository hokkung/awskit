package metric

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch/types"
)

type CloudWatchCollector struct {
	// buf *buffer.Buffer
	// cfg config.Config
}

func NewCloudWatchCollector() *CloudWatchCollector {
	return &CloudWatchCollector{}
}

func (m *CloudWatchCollector) Put(input PutMetricInput) error {
	// dimensions := append([]types.Dimension{
	// 	{
	// 		Name:  aws.String("env"),
	// 		Value: aws.String("value"), // from config
	// 	},
	// 	{
	// 		Name:  aws.String("service"),
	// 		Value: aws.String("value"), // from config
	// 	},
	// }, input.Dimensions...,
	// )

	// return m.buf.Push(PutMetricInput{
	// 	MetricName: input.MetricName,
	// 	Dimensions: dimensions,
	// 	Value:      input.Value,
	// 	Unit:       input.Unit,
	// 	CreatedAt:  input.CreatedAt,
	// })
	return nil
}
