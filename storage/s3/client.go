package s3

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// Client is a wrapper around [s3.Client] that holds bucket name.
type Client struct {
	cli    *s3.Client
	bucket string
}

// NewClient returns a new instance of a [Client].
//
// NOTE(dkharms): We might want to tweak smithy transport for
//   - IdleConnTimeout;
//   - MaxIdleConnsPerHost;
//
// And maybe we should add tracing support as well.
func NewClient(endpoint, accessKey, secretKey, region, bucket string) (*Client, error) {
	credp := credentials.NewStaticCredentialsProvider(accessKey, secretKey, "")

	cfg, err := config.LoadDefaultConfig(
		context.TODO(),
		config.WithRegion(region),
		config.WithBaseEndpoint(endpoint),
		config.WithCredentialsProvider(credp),
		config.WithClientLogMode(aws.ClientLogMode(0)),
	)

	if err != nil {
		return nil, fmt.Errorf("cannot load S3 config: %w", err)
	}

	s3cli := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.UsePathStyle = true
		o.DisableLogOutputChecksumValidationSkipped = true
	})

	return &Client{s3cli, bucket}, nil
}

func (c *Client) Exists(ctx context.Context, filename string) (bool, error) {
	_, err := c.cli.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(filename),
	})

	if err != nil {
		var s3err *s3types.NotFound
		if errors.As(err, &s3err) {
			return false, nil
		}
		return false, err
	}

	return true, nil
}

func (c *Client) Remove(ctx context.Context, filenames ...string) error {
	identifiers := make([]s3types.ObjectIdentifier, len(filenames))
	for i, filename := range filenames {
		identifiers[i] = s3types.ObjectIdentifier{Key: aws.String(filename)}
	}

	_, err := c.cli.DeleteObjects(ctx, &s3.DeleteObjectsInput{
		Bucket: aws.String(c.bucket),
		Delete: &s3types.Delete{Objects: identifiers},
	})

	return err
}

func (c *Client) AbortMultipart(ctx context.Context, key, uploadID string) error {
	_, err := c.cli.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket:   aws.String(c.bucket),
		Key:      aws.String(key),
		UploadId: aws.String(uploadID),
	})
	if err != nil {
		var notFound *s3types.NoSuchUpload
		if errors.As(err, &notFound) {
			return nil
		}
		return fmt.Errorf(
			"s3: cannot abort multipart upload key=%q upload id=%q: %w",
			key, uploadID, err,
		)
	}
	return nil
}

func (c *Client) AbortMultiparts(ctx context.Context, keyPrefix string, olderThan time.Duration) (int, error) {
	paginator := s3.NewListMultipartUploadsPaginator(c.cli, &s3.ListMultipartUploadsInput{
		Bucket: aws.String(c.bucket),
		Prefix: aws.String(keyPrefix),
	})

	var cutoff time.Time
	if olderThan > 0 {
		cutoff = time.Now().Add(-olderThan)
	}

	aborted := 0
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return aborted, fmt.Errorf("s3: cannot list multipart uploads with prefix=%q: %w", keyPrefix, err)
		}

		for _, upload := range page.Uploads {
			if !cutoff.IsZero() && (upload.Initiated == nil || upload.Initiated.After(cutoff)) {
				continue
			}

			_, err := c.cli.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
				Bucket:   aws.String(c.bucket),
				Key:      upload.Key,
				UploadId: upload.UploadId,
			})
			if err != nil {
				var notFound *s3types.NoSuchUpload
				if !errors.As(err, &notFound) {
					return aborted, fmt.Errorf(
						"s3: cannot abort multipart upload key=%q upload id=%q: %w",
						aws.ToString(upload.Key), aws.ToString(upload.UploadId), err,
					)
				}
			}
			aborted++
		}
	}

	return aborted, nil
}

func (c *Client) MaxRetryAttempts() int {
	return c.cli.Options().RetryMaxAttempts
}
