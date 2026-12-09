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

package azurestore_test

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/conduitio/conduit-objectstore/azurestore"
	"github.com/conduitio/conduit-objectstore/conformance"
	"github.com/conduitio/conduit-objectstore/store"
)

// Azurite's well-known development account.
const (
	azuriteAccount = "devstoreaccount1"
	azuriteKey     = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
)

// emulator returns the store of a fresh container on Azurite. Set
// OBJECTSTORE_AZURITE_ENDPOINT (for example http://127.0.0.1:56242). Without it
// the test is skipped.
func emulator(t *testing.T) (*azurestore.Azure, *container.Client) {
	t.Helper()
	ep := os.Getenv("OBJECTSTORE_AZURITE_ENDPOINT")
	if ep == "" {
		t.Skip("OBJECTSTORE_AZURITE_ENDPOINT not set")
	}
	cred, err := container.NewSharedKeyCredential(azuriteAccount, azuriteKey)
	if err != nil {
		t.Fatal(err)
	}
	name := "conf" + strings.ReplaceAll(conformance.KeyCounter("c")()[2:], "-", "")
	name = strings.ToLower(name)
	if len(name) > 60 {
		name = name[:60]
	}
	cc, err := container.NewClientWithSharedKeyCredential(ep+"/"+azuriteAccount+"/"+name, cred, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cc.Create(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	sc, err := service.NewClientWithSharedKeyCredential(ep+"/"+azuriteAccount, cred, nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := azurestore.New(cc, sc, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	return s, cc
}

// TestConformance_AzureStoredChecksum finds out whether the service keeps the
// MD5 of the request as the blob's MD5 property. It decides whether idempotent
// create is live on this service or in its fail-closed fallback. On Azurite it
// is the emulator's answer; the real account is the scheduled run.
func storedChecksum(t *testing.T, cc *container.Client) bool {
	t.Helper()
	s, err := azurestore.New(cc, nil, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	body := bytes.Repeat([]byte("md5-probe"), 100)
	if _, err := s.PutIfAbsent(context.Background(), "probe/md5", body, store.Options{}); err != nil {
		t.Fatal(err)
	}
	p, err := cc.NewBlobClient("probe/md5").GetProperties(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	sum := md5.Sum(body)
	has := len(p.ContentMD5) > 0
	if has && !bytes.Equal(p.ContentMD5, sum[:]) {
		t.Fatalf("the service holds an MD5 that is not the body's: %x", p.ContentMD5)
	}
	t.Logf("Azure stores the request Content-MD5 as the blob MD5 property: %v", has)
	return has
}

func TestConformance_AzureStoredChecksum(t *testing.T) {
	_, cc := emulator(t)
	storedChecksum(t, cc)
}

func TestConformance_Azure(t *testing.T) {
	s, cc := emulator(t)
	conformance.Run(t, conformance.Target{Store: s, Inspector: s, IdempotentCreate: storedChecksum(t, cc), NewKey: conformance.KeyCounter("conf")})
}

func TestAzure_ExistsAndProtection(t *testing.T) {
	s, _ := emulator(t)
	ok, err := s.Exists(context.Background())
	if err != nil || !ok {
		t.Fatalf("Exists = %v, %v", ok, err)
	}
	// Azurite has no immutability policy and reports no namespace flag: both
	// are errors, never "protected" and never "flat".
	if _, err := s.Protection(context.Background()); err == nil {
		t.Fatal("Protection must not report a container without an immutability policy as protected")
	}
	if _, err := s.HierarchicalNamespace(context.Background()); err == nil {
		t.Logf("this Azurite reports the namespace flag")
	}
}

func TestAzure_BoundAboveSingleRequestIsRefused(t *testing.T) {
	cc, _ := container.NewClientWithNoCredential("http://127.0.0.1:1/c", nil)
	if _, err := azurestore.New(cc, nil, 257<<20, false); err == nil {
		t.Fatal("a bound above the single Put Blob limit must be refused")
	}
}

// TestAzureStore_NeverStagesBlocks: whatever the object size up to the bound,
// the store sends one Put Blob and never stages a block or commits a block
// list. gocloud's Azure writer would do both above 8 MiB.
func TestAzureStore_NeverStagesBlocks(t *testing.T) {
	var mu sync.Mutex
	var puts int
	var bad []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("comp")
		mu.Lock()
		defer mu.Unlock()
		if q == "block" || q == "blocklist" || q == "appendblock" || q == "page" {
			bad = append(bad, r.Method+" comp="+q)
		}
		if r.Method == http.MethodPut && q == "" {
			puts++
		}
		buf := new(bytes.Buffer)
		_, _ = buf.ReadFrom(r.Body)
		sum := md5.Sum(buf.Bytes())
		w.Header().Set("ETag", `"0x1"`)
		w.Header().Set("Content-MD5", base64.StdEncoding.EncodeToString(sum[:]))
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()
	cc, err := container.NewClientWithNoCredential(srv.URL+"/acct/c", nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := azurestore.New(cc, nil, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{1 << 10, 9 << 20, 30 << 20} { // below, above and well above gocloud's 8 MiB block
		if _, err := s.PutIfAbsent(context.Background(), "k", make([]byte, n), store.Options{}); err != nil {
			t.Fatalf("%d bytes: %v", n, err)
		}
	}
	if len(bad) > 0 {
		t.Fatalf("staged blocks: %v", bad)
	}
	if puts != 3 {
		t.Fatalf("%d Put Blob requests for 3 objects", puts)
	}
	// Above the bound nothing is sent.
	before := puts
	if _, err := s.PutIfAbsent(context.Background(), "k2", make([]byte, int(s.MaxObjectBytes())+1), store.Options{}); err == nil {
		t.Fatal("a body above the bound must be refused")
	}
	if puts != before || len(bad) > 0 {
		t.Fatalf("a body above the bound reached the service: puts %d->%d bad %v", before, puts, bad)
	}
}
