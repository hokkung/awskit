package s3

type GetObjectInput struct {
	Bucket string
	Key    string
}

type GetObjectOutput struct {
	Content []byte
}

type PutObjectInput struct {
	Bucket      string
	Key         string
	Content     []byte
	ContentType string
}

type PutObjectOutput struct {
}
