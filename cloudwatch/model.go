package cloudwatch

import (
	"time"

	"github.com/aws/aws-sdk-go-v2/service/cloudwatch/types"
)

type PutMetricInput struct {
	MetricName string
	Value      float64
	Dimensions []types.Dimension
	Unit       types.StandardUnit
	CreatedAt  time.Time
}
