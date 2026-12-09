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

// Package azurestore is the Azure Blob Store. It uses the native azblob SDK and
// commits every object with ONE Put Blob request.
//
// # Why not gocloud.dev/blob
//
// gocloud's Azure writer always streams in 8 MiB blocks, so an object above
// 8 MiB commits through Put Block List: uncommitted blocks sit on the service
// until committed or collected, and the Content-MD5 on that path is a header
// the client sets. A single Put Blob has one request, one commit and a
// checksum the service verifies on arrival. The price is a hard bound on the
// object (MaxObjectBytes, under the 256 MiB single-request limit); the writer
// re-splits any encoded object above it, so the block-list path is never used.
// TestAzureStore_NeverStagesBlocks fails on any Put Block or Put Block List.
package azurestore

import (
	"bytes"
	"context"
	"crypto/md5" //nolint:gosec // Azure reports an MD5 for blobs; used to compare, not to protect
	"errors"
	"fmt"
	"net/http"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/streaming"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/conduitio/conduit-objectstore/codes"
	"github.com/conduitio/conduit-objectstore/internal/logsafe"
	"github.com/conduitio/conduit-objectstore/keys"
	"github.com/conduitio/conduit-objectstore/store"
)

// DefaultMaxObjectBytes is 200 MiB, under the 256 MiB single-request limit.
const DefaultMaxObjectBytes int64 = 200 << 20

// Family is the code family of this store's errors.
const Family = "azure"

// Azure implements store.Store and store.Inspector for one container.
type Azure struct {
	container *container.Client
	service   *service.Client // optional: needed to read protection
	max       int64
	hns       bool
	identity  *store.Identity
}

var (
	_ store.Store              = (*Azure)(nil)
	_ store.Inspector          = (*Azure)(nil)
	_ store.EmulatorIdentifier = (*Azure)(nil)
)

// New returns the store of a container. svc may be nil when the credential
// cannot read service properties; Protection then fails (fail closed at Open).
// maxObject 0 selects DefaultMaxObjectBytes; a value above the single-request
// limit is refused. hns selects the 63-segment key rule of a
// hierarchical-namespace account.
func New(c *container.Client, svc *service.Client, maxObject int64, hns bool) (*Azure, error) {
	if c == nil {
		return nil, errors.New("azurestore: a container client is required")
	}
	if maxObject <= 0 {
		maxObject = DefaultMaxObjectBytes
	}
	if maxObject > blockblob.MaxUploadBlobBytes {
		return nil, fmt.Errorf("azurestore: object bound %d is above the single Put Blob limit of %d", maxObject, blockblob.MaxUploadBlobBytes)
	}
	return &Azure{container: c, service: svc, max: maxObject, hns: hns}, nil
}

// NewWithSharedKey builds the clients from a shared key credential and records
// the account, key and URL they use, so that the emulator gate of the Open
// checks reads the identity of the client that makes the requests.
// containerURL is the container's URL, serviceURL the account's.
func NewWithSharedKey(containerURL, serviceURL, account, key string, maxObject int64, hns bool) (*Azure, error) {
	cred, err := container.NewSharedKeyCredential(account, key)
	if err != nil {
		return nil, err
	}
	cc, err := container.NewClientWithSharedKeyCredential(containerURL, cred, nil)
	if err != nil {
		return nil, err
	}
	sc, err := service.NewClientWithSharedKeyCredential(serviceURL, cred, nil)
	if err != nil {
		return nil, err
	}
	a, err := New(cc, sc, maxObject, hns)
	if err != nil {
		return nil, err
	}
	a.identity = &store.Identity{Account: account, Key: key, URL: containerURL}
	return a, nil
}

// EmulatorIdentity implements store.EmulatorIdentifier.
func (a *Azure) EmulatorIdentity() (store.Identity, bool) {
	if a.identity == nil {
		return store.Identity{}, false
	}
	return *a.identity, true
}

// MaxObjectBytes implements store.Store.
func (a *Azure) MaxObjectBytes() int64 { return a.max }

// Rules implements store.Store.
func (a *Azure) Rules() keys.Rules {
	if a.hns {
		return keys.AzureHNS
	}
	return keys.Azure
}

// PutIfAbsent implements store.Store with one Put Blob.
func (a *Azure) PutIfAbsent(ctx context.Context, key string, body []byte, o store.Options) (store.Outcome, error) {
	// Invariant 1: a body above the bound is never sent. Above the
	// single-request limit the SDK would stage blocks and commit with Put Block
	// List, which this store does not use.
	// guard: azure-single-put-bound tests=^TestAzureStore_NeverStagesBlocks$
	if int64(len(body)) > a.max {
		return 0, fmt.Errorf("the object is %d bytes and this store writes at most %d with a single Put Blob; the writer re-splits above the bound, so this is a bug", len(body), a.max)
	}
	sum := md5.Sum(body) //nolint:gosec // see import
	bb := a.container.NewBlockBlobClient(key)
	opts := &blockblob.UploadOptions{
		HTTPHeaders: &blob.HTTPHeaders{BlobContentType: strPtr(o.ContentType), BlobContentDisposition: strPtr(o.ContentDisposition)},
		// The service checks the MD5 of what arrived against this and answers
		// 400 on a mismatch.
		TransactionalContentMD5: sum[:],
	}
	// Invariant 1: If-None-Match: * makes this a create and never an overwrite
	// of an object whose records were acknowledged.
	// guard: azure-put-if-absent-not-overwrite tests=^TestConformance_Azure$
	conditionalCreate(opts)
	_, err := bb.Upload(ctx, streaming.NopCloser(bytes.NewReader(body)), opts)
	if err == nil {
		return store.Created, nil
	}
	if isConflict(err) {
		return a.alreadyExists(ctx, key, body, sum[:])
	}
	return 0, classify(err)
}

// classify gives a failure of the store a stable code. Unknown is never
// success.
func classify(err error) error {
	status := 0
	var re *azcore.ResponseError
	if errors.As(err, &re) {
		status = re.StatusCode
	}
	if bloberror.HasCode(err, bloberror.ContainerNotFound) {
		status = http.StatusNotFound
	}
	return store.FromStatus(Family, status, err)
}

func conditionalCreate(o *blockblob.UploadOptions) {
	o.AccessConditions = &blob.AccessConditions{ModifiedAccessConditions: &blob.ModifiedAccessConditions{IfNoneMatch: to.Ptr(azcore.ETagAny)}}
}

func strPtr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func isConflict(err error) bool {
	if bloberror.HasCode(err, bloberror.BlobAlreadyExists, bloberror.ConditionNotMet) {
		return true
	}
	var re *azcore.ResponseError
	return errors.As(err, &re) && (re.StatusCode == http.StatusConflict || re.StatusCode == http.StatusPreconditionFailed)
}

// alreadyExists decides what an existing blob under the key means.
//
// Invariant 1: the records are acknowledged only when the blob's size and the
// MD5 property the service holds equal the body's. A blob without an MD5
// property cannot be compared and is a conflict (a duplicate on redelivery,
// never a loss).
func (a *Azure) alreadyExists(ctx context.Context, key string, body, sum []byte) (store.Outcome, error) {
	props, err := a.container.NewBlobClient(key).GetProperties(ctx, nil)
	if err != nil {
		return 0, classify(fmt.Errorf("the blob already exists and reading it back failed, so it cannot be shown to be this writer's own: %w", err))
	}
	size := int64(-1)
	if props.ContentLength != nil {
		size = *props.ContentLength
	}
	// guard: azure-read-back-before-already-identical tests=^TestConformance_Azure$
	if size != int64(len(body)) || len(props.ContentMD5) == 0 || !bytes.Equal(props.ContentMD5, sum) {
		return 0, codes.New(Family, codes.KeyExists, "the blob already exists (key hash %s) and is not provably this writer's own (size %d, want %d; the service MD5 must be present and equal), "+
			"so it was not overwritten and the records are not acknowledged", logsafe.KeyHash([]byte(key)), size, len(body))
	}
	return store.AlreadyIdentical, nil
}

// Exists implements store.Inspector.
func (a *Azure) Exists(ctx context.Context) (bool, error) {
	_, err := a.container.GetProperties(ctx, nil)
	if bloberror.HasCode(err, bloberror.ContainerNotFound) {
		return false, nil
	}
	return err == nil, err
}

// ErrProtectionUnverifiable is returned by Protection when the container's
// deletion protection cannot be shown complete.
var ErrProtectionUnverifiable = errors.New("deletion protection cannot be verified")

// Protection implements store.Inspector.
//
// Blob soft delete does not count by itself. The design requires blob
// versioning or blob soft delete AND container soft delete (or an immutability
// policy): with blob soft delete alone, deleting the container deletes every
// blob in it with no recovery. The azblob SDK reads blob soft delete (service
// properties) and the container's immutability policy, but not blob versioning
// and not container soft delete, which are management-plane settings. So only
// an immutability policy can be shown here; anything else is an error and the
// caller refuses Open unless the operator opts out (allowUnprotectedBucket).
func (a *Azure) Protection(ctx context.Context) (store.Protection, error) {
	var p store.Protection
	if a.service == nil {
		return p, fmt.Errorf("%w: no service client (the credential cannot read service properties)", ErrProtectionUnverifiable)
	}
	if _, err := a.service.GetProperties(ctx, nil); err != nil {
		return p, fmt.Errorf("%w: reading the service properties: %w", ErrProtectionUnverifiable, err)
	}
	cp, err := a.container.GetProperties(ctx, nil)
	if err != nil {
		return p, fmt.Errorf("%w: reading the container properties: %w", ErrProtectionUnverifiable, err)
	}
	if (cp.HasImmutabilityPolicy != nil && *cp.HasImmutabilityPolicy) || (cp.IsImmutableStorageWithVersioningEnabled != nil && *cp.IsImmutableStorageWithVersioningEnabled) {
		p.Retention = true
		return p, nil
	}
	return p, fmt.Errorf("%w: the container has no immutability policy, and container soft delete and blob versioning cannot be read with the Azure Blob data-plane API; "+
		"blob soft delete alone does not protect a deleted container", ErrProtectionUnverifiable)
}

// HierarchicalNamespace implements store.Inspector from Get Account
// Information. A response without the flag is an error, not "flat".
func (a *Azure) HierarchicalNamespace(ctx context.Context) (bool, error) {
	info, err := a.container.GetAccountInfo(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("reading whether the account has a hierarchical namespace: %w", err)
	}
	if info.IsHierarchicalNamespaceEnabled == nil {
		return false, fmt.Errorf("the service did not say whether the account has a hierarchical namespace: %w", store.ErrHNSFlagMissing)
	}
	return *info.IsHierarchicalNamespaceEnabled, nil
}

// ReadObject implements store.Inspector. The identity is the blob's ETag,
// which changes whenever the blob is rewritten.
func (a *Azure) ReadObject(ctx context.Context, key string) ([]byte, string, error) {
	resp, err := a.container.NewBlobClient(key).DownloadStream(ctx, nil)
	if bloberror.HasCode(err, bloberror.BlobNotFound) {
		return nil, "", store.ErrNotFound
	}
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(resp.Body); err != nil {
		return nil, "", err
	}
	id := ""
	if resp.ETag != nil {
		id = string(*resp.ETag)
	}
	return buf.Bytes(), id, nil
}
