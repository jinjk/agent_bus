package s3x

import (
	"agentbus/registry/internal/config"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awscfg "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"io"
	"time"
)

type Store struct {
	Client *s3.Client
	Signer *s3.PresignClient
	Bucket string
}
type Object struct {
	Path        string `json:"path"`
	Size        int64  `json:"size"`
	SHA256      string `json:"sha256"`
	ContentType string `json:"content_type"`
	Version     string `json:"object_version,omitempty"`
}
type Upload struct {
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers"`
}

func New(ctx context.Context, c config.Config) (*Store, error) {
	cfg, e := awscfg.LoadDefaultConfig(ctx, awscfg.WithRegion(c.S3Region), awscfg.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(c.S3Key, c.S3Secret, "")))
	if e != nil {
		return nil, e
	}
	client := s3.NewFromConfig(cfg, func(o *s3.Options) { o.BaseEndpoint = aws.String(c.S3Endpoint); o.UsePathStyle = true })
	public := s3.NewFromConfig(cfg, func(o *s3.Options) { o.BaseEndpoint = aws.String(c.S3PublicEndpoint); o.UsePathStyle = true })
	return &Store{client, s3.NewPresignClient(public), c.S3Bucket}, nil
}
func (s *Store) Bootstrap(ctx context.Context) error {
	if _, e := s.Client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: &s.Bucket}); e != nil {
		if _, e = s.Client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &s.Bucket}); e != nil {
			return e
		}
	}
	_, e := s.Client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{Bucket: &s.Bucket, VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled}})
	return e
}
func (s *Store) Ready(ctx context.Context) error {
	_, e := s.Client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: &s.Bucket})
	return e
}
func (s *Store) PutURL(ctx context.Context, key string, o Object) (Upload, error) {
	sum, e := hex.DecodeString(o.SHA256)
	if e != nil {
		return Upload{}, e
	}
	checksum := base64.StdEncoding.EncodeToString(sum)
	p, e := s.Signer.PresignPutObject(ctx, &s3.PutObjectInput{Bucket: &s.Bucket, Key: &key, ContentLength: &o.Size, ContentType: &o.ContentType, ChecksumSHA256: &checksum, IfNoneMatch: aws.String("*")}, func(p *s3.PresignOptions) {
		p.Expires = 15 * time.Minute
		// MinIO checks the uploaded bytes against the signed checksum header.
		// A checksum hoisted into the query is not enforced on PUT.
		p.Presigner = v4.NewSigner(func(o *v4.SignerOptions) {
			o.DisableURIPathEscaping = true
			o.DisableHeaderHoisting = true
		})
	})
	if e != nil {
		return Upload{}, e
	}
	headers := map[string]string{}
	for k, v := range p.SignedHeader {
		if len(v) > 0 {
			headers[k] = v[0]
		}
	}
	return Upload{p.URL, headers}, nil
}
func (s *Store) GetURL(ctx context.Context, key, version string) (string, error) {
	in := &s3.GetObjectInput{Bucket: &s.Bucket, Key: &key}
	if version != "" {
		in.VersionId = &version
	}
	p, e := s.Signer.PresignGetObject(ctx, in, func(p *s3.PresignOptions) { p.Expires = 10 * time.Minute })
	if e != nil {
		return "", e
	}
	return p.URL, nil
}

// Verify streams each object, avoiding dependence on a backend's checksum HEAD support.
func (s *Store) Verify(ctx context.Context, key string, o Object, limit int64) ([]byte, string, error) {
	if o.Size < 0 || o.Size > limit {
		return nil, "", fmt.Errorf("size limit exceeded")
	}
	got, e := s.Client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.Bucket, Key: &key})
	if e != nil {
		return nil, "", e
	}
	defer got.Body.Close()
	b, e := io.ReadAll(io.LimitReader(got.Body, o.Size+1))
	if e != nil {
		return nil, "", e
	}
	sum := sha256.Sum256(b)
	if int64(len(b)) != o.Size || hex.EncodeToString(sum[:]) != o.SHA256 {
		return nil, "", fmt.Errorf("size or sha256 mismatch")
	}
	return b, aws.ToString(got.VersionId), nil
}
