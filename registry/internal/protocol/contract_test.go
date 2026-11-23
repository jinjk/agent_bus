package protocol

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSharedVectors(t *testing.T) {
	for _, folder := range []string{"valid", "invalid"} {
		paths, err := filepath.Glob(filepath.Join("..", "..", "..", "schemas", "vectors", folder, "*"))
		if err != nil || len(paths) == 0 {
			t.Fatalf("no vectors: %v", err)
		}
		for _, path := range paths {
			ext := filepath.Ext(path)
			if ext == ".expect" {
				continue
			}
			t.Run(folder+"/"+filepath.Base(path), func(t *testing.T) {
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				code := ""
				if ext == ".md" {
					_, body, err := Parse(data)
					if err != nil {
						code, _, _ = strings.Cut(err.Error(), ":")
					} else if !strings.HasSuffix(string(body), "\r\n") {
						t.Fatal("body line endings changed")
					}
				} else {
					var value any
					if json.Unmarshal(data, &value) != nil || Validate("envelope.v1.json", value) != nil {
						code = "InvalidEnvelope"
					}
				}
				want := ""
				if folder == "invalid" {
					expected, err := os.ReadFile(strings.TrimSuffix(path, ext) + ".expect")
					if err != nil {
						t.Fatal(err)
					}
					want = strings.TrimSpace(string(expected))
				}
				if code != want {
					t.Fatalf("got %q, want %q", code, want)
				}
			})
		}
	}
}
