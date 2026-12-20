package s3x

import (
	"agentbus/registry/internal/config"
	"context"
	"net/http"
	"strings"
	"testing"
)

func TestPresignedUploadIncludesChecksumHeader(t *testing.T) {
	ctx := context.Background()
	store, err := New(ctx, config.Config{S3Key: "test", S3Secret: "test", S3Bucket: "agent-bus", S3Region: "us-east-1", S3PublicEndpoint: "http://localhost:19000"})
	if err != nil {
		t.Fatal(err)
	}
	upload, err := store.PutURL(ctx, "project/module name/role/test.md", Object{SHA256: strings.Repeat("00", 32), Size: 100, ContentType: "text/markdown"})
	if err != nil {
		t.Fatal(err)
	}
	headers := http.Header{}
	for name, value := range upload.Headers {
		headers.Set(name, value)
	}
	if headers.Get("X-Amz-Checksum-Sha256") == "" || headers.Get("If-None-Match") != "*" {
		t.Fatal("missing checksum or overwrite protection")
	}
}
