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

package azurestore

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/conduitio/conduit-objectstore/codes"
)

func TestClassify(t *testing.T) {
	for status, want := range map[int]struct {
		code  codes.Code
		retry bool
	}{
		503: {codes.StoreUnavailable, true}, 429: {codes.StoreUnavailable, true}, 500: {codes.StoreUnavailable, true},
		403: {codes.StoreDenied, false}, 401: {codes.StoreDenied, false}, 404: {codes.BucketMissing, false},
		501: {codes.ConditionalWritesUnsupported, false}, 418: {codes.StoreError, false},
	} {
		err := classify(&azcore.ResponseError{StatusCode: status})
		if !codes.Is(err, want.code) || codes.Retryable(err) != want.retry {
			t.Errorf("status %d: %v", status, err)
		}
	}
	if err := classify(errors.New("who knows")); !codes.Is(err, codes.StoreError) || codes.Retryable(err) {
		t.Errorf("an unknown error must be store_error and not retryable: %v", err)
	}
}

// fakeService answers the three reads Protection and HierarchicalNamespace
// make, with the given account and container state.
func fakeService(t *testing.T, softDelete, immutable bool, hns *bool, failService bool) (*Azure, func()) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch {
		case q.Get("restype") == "service" && q.Get("comp") == "properties":
			if failService {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprintf(w, `<?xml version="1.0"?><StorageServiceProperties><DeleteRetentionPolicy><Enabled>%v</Enabled><Days>7</Days></DeleteRetentionPolicy></StorageServiceProperties>`, softDelete)
		case q.Get("restype") == "account" && q.Get("comp") == "properties":
			if hns != nil {
				w.Header().Set("x-ms-is-hns-enabled", fmt.Sprint(*hns))
			}
			w.WriteHeader(http.StatusOK)
		case q.Get("restype") == "container":
			w.Header().Set("ETag", `"0x1"`)
			w.Header().Set("x-ms-has-immutability-policy", fmt.Sprint(immutable))
			w.Header().Set("x-ms-has-legal-hold", "false")
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	cc, err := container.NewClientWithNoCredential(srv.URL+"/acct/c", nil)
	if err != nil {
		t.Fatal(err)
	}
	sc, err := service.NewClientWithNoCredential(srv.URL+"/acct", nil)
	if err != nil {
		t.Fatal(err)
	}
	a, err := New(cc, sc, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	return a, srv.Close
}

// Blob soft delete alone does not protect a deleted container: Protection must
// not report protection from it.
func TestProtection_BlobSoftDeleteAloneIsNotProtection(t *testing.T) {
	a, done := fakeService(t, true, false, nil, false)
	defer done()
	p, err := a.Protection(context.Background())
	if !errors.Is(err, ErrProtectionUnverifiable) {
		t.Fatalf("err = %v, want ErrProtectionUnverifiable", err)
	}
	if p.Protected() {
		t.Fatalf("blob soft delete alone must not count as protection: %+v", p)
	}
}

func TestProtection_ImmutabilityPolicyCounts(t *testing.T) {
	a, done := fakeService(t, false, true, nil, false)
	defer done()
	p, err := a.Protection(context.Background())
	if err != nil || !p.Protected() || !p.Retention {
		t.Fatalf("p=%+v err=%v", p, err)
	}
}

func TestProtection_ServicePropertiesDeniedIsUnverifiable(t *testing.T) {
	a, done := fakeService(t, true, true, nil, true)
	defer done()
	if _, err := a.Protection(context.Background()); !errors.Is(err, ErrProtectionUnverifiable) {
		t.Fatalf("err = %v", err)
	}
}

func TestHierarchicalNamespace(t *testing.T) {
	yes, no := true, false
	for name, tc := range map[string]struct {
		hns     *bool
		want    bool
		wantErr bool
	}{"hns": {&yes, true, false}, "flat": {&no, false, false}, "flag missing is an error, not flat": {nil, false, true}} {
		t.Run(name, func(t *testing.T) {
			a, done := fakeService(t, false, false, tc.hns, false)
			defer done()
			got, err := a.HierarchicalNamespace(context.Background())
			if (err != nil) != tc.wantErr || got != tc.want {
				t.Fatalf("got=%v err=%v", got, err)
			}
		})
	}
}

// The emulator identity comes from the credential the client really uses.
func TestNewWithSharedKey_RecordsTheIdentityOfItsClient(t *testing.T) {
	a, err := NewWithSharedKey("http://127.0.0.1:10000/acct/c", "http://127.0.0.1:10000/acct", "acct", "a2V5", 0, false)
	if err != nil {
		t.Fatal(err)
	}
	id, ok := a.EmulatorIdentity()
	if !ok || id.Account != "acct" || id.Key != "a2V5" || id.URL != "http://127.0.0.1:10000/acct/c" {
		t.Fatalf("identity = %+v ok=%v", id, ok)
	}
	cc, _ := container.NewClientWithNoCredential("http://127.0.0.1:10000/acct/c?sig=x", nil)
	b, _ := New(cc, nil, 0, false)
	if _, ok := b.EmulatorIdentity(); ok {
		t.Fatal("a store not built from a shared key has no emulator identity")
	}
}
