package pipeline

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// BlobStore stores gzip objects under content-addressed keys.
type BlobStore interface {
	Put(context.Context, string, string) error
	Open(context.Context, string) (io.ReadCloser, error)
	Remove(context.Context, string) error
}

type fileBlobStore string

func (s fileBlobStore) Put(_ context.Context, key, body string) error {
	return writeSnapshotGzip(filepath.Join(string(s), key), body)
}

func (s fileBlobStore) Open(_ context.Context, key string) (io.ReadCloser, error) {
	return os.Open(filepath.Join(string(s), key))
}

func (s fileBlobStore) Remove(_ context.Context, key string) error {
	err := os.Remove(filepath.Join(string(s), key))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

type minioBlobStore struct {
	client *minio.Client
	bucket string
}

func NewMinIOBlobStore(ctx context.Context, endpoint, bucket, accessKey, secretKey string) (BlobStore, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || (u.Scheme != "http" && u.Scheme != "https") ||
		(u.Path != "" && u.Path != "/") || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("MinIO endpoint must be an HTTP(S) origin")
	}
	if bucket == "" || accessKey == "" || secretKey == "" {
		return nil, fmt.Errorf("MinIO bucket, access key and secret key are required")
	}
	client, err := minio.New(u.Host, &minio.Options{
		Creds: credentials.NewStaticV4(accessKey, secretKey, ""), Secure: u.Scheme == "https",
		BucketLookup: minio.BucketLookupPath,
	})
	if err != nil {
		return nil, err
	}
	exists, err := client.BucketExists(ctx, bucket)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, fmt.Errorf("MinIO bucket %q does not exist", bucket)
	}
	return &minioBlobStore{client: client, bucket: bucket}, nil
}

func (s *minioBlobStore) Put(ctx context.Context, key, body string) error {
	data, err := gzipSnapshot(body)
	if err != nil {
		return err
	}
	opts := minio.PutObjectOptions{ContentType: "application/gzip", DisableMultipart: true}
	opts.SetMatchETagExcept("*")
	_, err = s.client.PutObject(ctx, s.bucket, key, bytes.NewReader(data), int64(len(data)), opts)
	if minio.ToErrorResponse(err).Code == "PreconditionFailed" {
		return nil
	}
	return err
}

func (s *minioBlobStore) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	return s.client.GetObject(ctx, s.bucket, key, minio.GetObjectOptions{})
}

func (s *minioBlobStore) Remove(ctx context.Context, key string) error {
	return s.client.RemoveObject(ctx, s.bucket, key, minio.RemoveObjectOptions{})
}

func (s *Store) captureBlobStore() BlobStore {
	if s.CaptureBlobs != nil {
		return s.CaptureBlobs
	}
	return fileBlobStore(s.SnapshotDir)
}

func (s *Store) readCaptureBlob(ctx context.Context, blob captureBlob) (string, error) {
	read := func(store BlobStore) (string, error) {
		object, err := store.Open(ctx, blob.ObjectKey)
		if err != nil {
			return "", fmt.Errorf("open capture gzip %s: %w", blob.ContentSHA256, err)
		}
		defer object.Close()
		return decodeSnapshotBody(object, blob.ContentSHA256)
	}
	body, err := read(s.captureBlobStore())
	var response minio.ErrorResponse
	if s.CaptureBlobs != nil && errors.As(err, &response) && response.Code == "NoSuchKey" {
		// Existing captures keep their local object keys when switching backends.
		return read(fileBlobStore(s.SnapshotDir))
	}
	return body, err
}
