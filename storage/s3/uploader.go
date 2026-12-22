package s3

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"go.uber.org/zap"

	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/storage"
)

const abortUploadTimeout = 15 * time.Second

var (
	_ storage.Uploader = (*uploader)(nil)
)

type uploader struct {
	c       *Client
	manager *manager.Uploader
}

func NewUploader(c *Client) *uploader {
	return &uploader{c: c, manager: manager.NewUploader(c.cli)}
}

func (u *uploader) Upload(ctx context.Context, key string, r storage.ImmutableFile) error {
	_, err := u.manager.Upload(ctx, &s3.PutObjectInput{
		Bucket: aws.String(u.c.bucket),
		Key:    aws.String(key),
		Body:   r,
	})

	if err != nil {
		u.abortFailedUpload(key, err)
		return fmt.Errorf(
			"s3: cannot upload file=%q as object=%q: %w",
			r.Name(), key, err,
		)
	}

	return nil
}

func (u *uploader) abortFailedUpload(key string, err error) {
	var mf manager.MultiUploadFailure
	if !errors.As(err, &mf) || mf.UploadID() == "" {
		return
	}

	uploadID := mf.UploadID()
	go func() {
		actx, cancel := context.WithTimeout(context.Background(), abortUploadTimeout)
		defer cancel()

		if aerr := u.c.AbortMultipart(actx, key, uploadID); aerr != nil {
			logger.Warn(
				"cannot abort failed multipart upload",
				zap.String("key", key),
				zap.String("upload_id", uploadID),
				zap.Error(aerr),
			)
		}
	}()
}
