package metric

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch/types"
	"github.com/globocom/go-buffer/v2"
)

type Config struct {
	Env         string
	ServiceName string
}

type CloudWatchCollector struct {
	buf *buffer.Buffer
	cfg Config
}

func NewCloudWatchCollector(cfg Config, buf *buffer.Buffer) *CloudWatchCollector {
	return &CloudWatchCollector{
		cfg: cfg,
		buf: buf,
	}
}

func (m *CloudWatchCollector) Put(input PutMetricInput) error {
	dimensions := append([]types.Dimension{
		{
			Name:  aws.String("env"),
			Value: aws.String(m.cfg.Env),
		},
		{
			Name:  aws.String("service"),
			Value: aws.String(m.cfg.ServiceName),
		},
	}, input.Dimensions...,
	)

	return m.buf.Push(PutMetricInput{
		MetricName: input.MetricName,
		Dimensions: dimensions,
		Value:      input.Value,
		Unit:       input.Unit,
		CreatedAt:  input.CreatedAt,
	})
}
