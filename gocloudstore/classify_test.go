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

package gocloudstore

import (
	"errors"
	"testing"

	"github.com/conduitio/conduit-objectstore/codes"
	"google.golang.org/api/googleapi"
)

func TestClassify(t *testing.T) {
	g := &GCS{family: Family}
	for status, want := range map[int]struct {
		code  codes.Code
		retry bool
	}{
		503: {codes.StoreUnavailable, true}, 429: {codes.StoreUnavailable, true}, 500: {codes.StoreUnavailable, true},
		403: {codes.StoreDenied, false}, 401: {codes.StoreDenied, false}, 404: {codes.BucketMissing, false},
		501: {codes.ConditionalWritesUnsupported, false}, 418: {codes.StoreError, false},
	} {
		err := g.classify(&googleapi.Error{Code: status})
		if !codes.Is(err, want.code) || codes.Retryable(err) != want.retry {
			t.Errorf("status %d: %v", status, err)
		}
	}
	if err := g.classify(errors.New("who knows")); !codes.Is(err, codes.StoreError) || codes.Retryable(err) {
		t.Errorf("an unknown error must be store_error and not retryable: %v", err)
	}
}
