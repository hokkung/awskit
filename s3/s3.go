package s3

import (
	"bytes"
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"

	cd "github.com/aws/aws-sdk-go-v2/service/cloudwatch/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/hokkung/awskit/metric"
	"go.uber.org/zap"
)

var (
	minMultipartUploadSize int64 = 6 * 1024 * 1024
)

type S3 struct {
	client *s3.Client
	logger *zap.Logger
	metric CloudWatchMetric
}

func New(client *s3.Client, logger *zap.Logger) *S3 {
	return &S3{
		client: client,
		logger: logger,
	}
}

func (s *S3) GetObject(ctx context.Context, req *GetObjectInput) (*GetObjectOutput, error) {
	start := time.Now().UTC()
	defer func() {
		s.stampLatency(start, "GetObject")
	}()

	res, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(req.Bucket),
		Key:    aws.String(req.Key),
	})
	if err != nil {
		return nil, err
	}

	buf := new(bytes.Buffer)
	if _, err := buf.ReadFrom(res.Body); err != nil {
		return nil, err
	}
	return &GetObjectOutput{Content: buf.Bytes()}, nil
}

func (s *S3) PutObject(ctx context.Context, req *PutObjectInput) (*PutObjectOutput, error) {
	start := time.Now().UTC()
	defer func() {
		s.stampLatency(start, "GetObject")
	}()

	buffer := bytes.NewReader(req.Content)
	size := buffer.Size()

	if size >= minMultipartUploadSize {
		uploader := manager.NewUploader(s.client, func(u *manager.Uploader) {
			u.PartSize = minMultipartUploadSize
		})
		_, err := uploader.Upload(ctx, &s3.PutObjectInput{
			Bucket:            aws.String(req.Bucket),
			Key:               aws.String(req.Key),
			Body:              buffer,
			ContentType:       aws.String(req.ContentType),
			ContentEncoding:   aws.String("gzip"),
			ChecksumAlgorithm: types.ChecksumAlgorithmCrc32c,
		})
		if err != nil {
			return nil, err
		}
		return &PutObjectOutput{}, nil
	}

	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:      aws.String(req.Bucket),
		Key:         aws.String(req.Key),
		Body:        buffer,
		ContentType: aws.String(req.ContentType),
	})
	if err != nil {
		return nil, err
	}
	return &PutObjectOutput{}, nil
}

func (s *S3) stampLatency(start time.Time, operation string) {
	now := time.Now().UTC()
	if err := s.metric.Put(metric.PutMetricInput{
		MetricName: "s3_client_duration",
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
