package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

type Config struct {
	DatabaseURL, NATSURL, NATSUser, NATSPassword, S3Endpoint, S3PublicEndpoint, S3Region, S3Bucket, S3Key, S3Secret, AdminToken, Listen, Environment string
	LeaseSeconds                                                                                                                                     int
}

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
func Load() (Config, error) {
	c := Config{DatabaseURL: os.Getenv("DATABASE_URL"), NATSURL: env("NATS_URL", "nats://localhost:4222"), NATSUser: os.Getenv("NATS_USER"), NATSPassword: os.Getenv("NATS_PASSWORD"), S3Endpoint: env("S3_ENDPOINT", "http://localhost:9000"), S3PublicEndpoint: env("S3_PUBLIC_ENDPOINT", env("S3_ENDPOINT", "http://localhost:9000")), S3Region: env("S3_REGION", "us-east-1"), S3Bucket: env("S3_BUCKET", "agent-bus"), S3Key: os.Getenv("S3_ACCESS_KEY"), S3Secret: os.Getenv("S3_SECRET_KEY"), AdminToken: os.Getenv("ADMIN_TOKEN"), Listen: env("LISTEN_ADDR", ":8080"), Environment: env("ENV", "dev"), LeaseSeconds: 300}
	if v := os.Getenv("LEASE_SECONDS"); v != "" {
		n, e := strconv.Atoi(v)
		if e != nil || n < 3 || n > 300 {
			return c, fmt.Errorf("LEASE_SECONDS must be 3..300")
		}
		c.LeaseSeconds = n
	}
	if c.DatabaseURL == "" || c.S3Key == "" || c.S3Secret == "" || len(c.AdminToken) < 32 {
		return c, fmt.Errorf("DATABASE_URL, S3_ACCESS_KEY, S3_SECRET_KEY and ADMIN_TOKEN (at least 32 chars) are required")
	}
	// Production TLS and credential issuance require a deployment-specific auth provider.
	if c.Environment != "dev" {
		return c, fmt.Errorf("this MVP supports ENV=dev only; production hardening is not yet implemented")
	}
	if strings.ContainsAny(c.S3Bucket, "/\\") {
		return c, fmt.Errorf("invalid bucket")
	}
	return c, nil
}
