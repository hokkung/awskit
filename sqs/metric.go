package sqs

import "github.com/hokkung/awskit/metric"

type CloudWatchMetric interface {
	Put(intput metric.PutMetricInput) error
}
