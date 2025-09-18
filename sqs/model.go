package sqs

type SendMessageInput struct {
	QueueUrl               string
	MessageBody            string
	MessageDeduplicationID string
	MessageGroupID         string
	MessageAttributes      map[string]string
}

type ReceiveMessageInput struct {
	QueueUrl            string
	MaxNumberOdMessages int32
	WaitTimeSeconds     int32
}

type DeleteMessageInput struct {
	QueueUrl      string
	ReceiptHandle string
}
