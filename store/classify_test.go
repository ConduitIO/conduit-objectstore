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

package store

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"

	"github.com/conduitio/conduit-objectstore/codes"
)

type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

var _ net.Error = timeoutError{}

func TestFromStatus(t *testing.T) {
	cause := errors.New("raw")
	for _, tc := range []struct {
		name   string
		status int
		err    error
		code   codes.Code
		retry  bool
	}{
		{"throttled", 429, cause, codes.StoreUnavailable, true},
		{"500", 500, cause, codes.StoreUnavailable, true},
		{"503", 503, cause, codes.StoreUnavailable, true},
		{"timeout", 0, timeoutError{}, codes.StoreUnavailable, true},
		{"eof", 0, io.ErrUnexpectedEOF, codes.StoreUnavailable, true},
		{"401", 401, cause, codes.StoreDenied, false},
		{"403", 403, cause, codes.StoreDenied, false},
		{"404", 404, cause, codes.BucketMissing, false},
		{"501", 501, cause, codes.ConditionalWritesUnsupported, false},
		{"unknown 418", 418, cause, codes.StoreError, false},
		{"no status, not transport", 0, cause, codes.StoreError, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := FromStatus("fam", tc.status, tc.err)
			if err == nil {
				t.Fatal("an unrecognised failure must never become success")
			}
			if !codes.Is(err, tc.code) || codes.Retryable(err) != tc.retry {
				t.Fatalf("err = %v, want code %s retry=%v", err, tc.code, tc.retry)
			}
			if !errors.Is(err, tc.err) {
				t.Fatal("the original error must stay reachable")
			}
		})
	}
	// Already coded errors pass through; a canceled context is not a store failure.
	coded := codes.New("fam", codes.KeyExists, "x")
	if FromStatus("fam", 500, coded) != error(coded) {
		t.Fatal("a coded error must not be re-wrapped")
	}
	if err := FromStatus("fam", 503, context.Canceled); !errors.Is(err, context.Canceled) || codes.Retryable(err) {
		t.Fatalf("a canceled context is returned as it is: %v", err)
	}
	if FromStatus("fam", 200, nil) != nil {
		t.Fatal("nil stays nil")
	}
}
