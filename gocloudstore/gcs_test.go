// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gocloudstore_test

import (
	"context"
	"os"
	"testing"

	"cloud.google.com/go/storage"
	"github.com/conduitio/conduit-objectstore/conformance"
	"github.com/conduitio/conduit-objectstore/gocloudstore"
	"google.golang.org/api/option"
)

// emulator returns the store of a fresh bucket on fake-gcs-server. Set
// OBJECTSTORE_GCS_ENDPOINT (for example http://localhost:56241/storage/v1/).
// Without it the test is skipped: the emulator is the protocol oracle, not a
// unit-test dependency.
func emulator(t *testing.T) *gocloudstore.GCS {
	t.Helper()
	ep := os.Getenv("OBJECTSTORE_GCS_ENDPOINT")
	if ep == "" {
		t.Skip("OBJECTSTORE_GCS_ENDPOINT not set")
	}
	ctx := context.Background()
	// Explicit endpoint, no credentials: the client never reaches for ambient
	// ones.
	c, err := storage.NewClient(ctx, option.WithEndpoint(ep), option.WithoutAuthentication())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	bucket := "conf-" + conformance.KeyCounter("b")()[2:]
	bucket = sanitize(bucket)
	if err := c.Bucket(bucket).Create(ctx, "p", nil); err != nil {
		t.Fatal(err)
	}
	s, err := gocloudstore.New(ctx, c, bucket, 0)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func sanitize(s string) string {
	out := []byte{}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' {
			out = append(out, c)
		} else {
			out = append(out, '-')
		}
	}
	return string(out)
}

func TestConformance_GCS(t *testing.T) {
	s := emulator(t)
	conformance.Run(t, conformance.Target{Store: s, Inspector: s, IdempotentCreate: true, NewKey: conformance.KeyCounter("conf")})
}

func TestGCS_ExistsAndProtection(t *testing.T) {
	s := emulator(t)
	ok, err := s.Exists(context.Background())
	if err != nil || !ok {
		t.Fatalf("Exists = %v, %v", ok, err)
	}
	if _, err := s.Protection(context.Background()); err != nil {
		t.Fatalf("Protection: %v", err)
	}
}
