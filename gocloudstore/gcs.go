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

// Package gocloudstore is the GCS Store. It writes through gocloud.dev/blob
// (gcsblob), which owns the conditional-write plumbing, and reads attributes
// through the storage client for the checks gocloud does not expose.
//
// # Commit point
//
// The object exists when Writer.Close returns success: a non-appendable upload
// is finalized there, with the precondition DoesNotExist (HTTP 412 when the key
// is taken). A failed or abandoned upload is not an object.
package gocloudstore

import (
	"bytes"
	"context"
	"crypto/md5" //nolint:gosec // GCS reports the MD5 of an object; used to compare, not to protect
	"errors"
	"fmt"
	"hash/crc32"
	"net/http"
	"strconv"

	"cloud.google.com/go/storage"
	"github.com/conduitio/conduit-objectstore/codes"
	"github.com/conduitio/conduit-objectstore/internal/logsafe"
	"github.com/conduitio/conduit-objectstore/keys"
	"github.com/conduitio/conduit-objectstore/store"
	"gocloud.dev/blob"
	"gocloud.dev/blob/gcsblob"
	"gocloud.dev/gcerrors"
	"google.golang.org/api/googleapi"
)

// DefaultMaxObjectBytes is the core's object bound: 256 MiB.
const DefaultMaxObjectBytes int64 = 256 << 20

// Family is the code family of this store's errors.
const Family = "gcs"

// GCS implements store.Store and store.Inspector for one bucket.
type GCS struct {
	name   string
	client *storage.Client
	bucket *blob.Bucket
	max    int64
	family string
}

var (
	_ store.Store     = (*GCS)(nil)
	_ store.Inspector = (*GCS)(nil)
)

// New returns the store of a bucket. The caller builds client with explicit
// credentials (or an emulator endpoint) and owns it; the connector never lets
// the client fall back to ambient credentials. maxObject 0 selects
// DefaultMaxObjectBytes.
func New(ctx context.Context, client *storage.Client, bucketName string, maxObject int64) (*GCS, error) {
	b, err := gcsblob.OpenBucket(ctx, nil, bucketName, &gcsblob.Options{Client: client})
	if err != nil {
		return nil, err
	}
	if maxObject <= 0 {
		maxObject = DefaultMaxObjectBytes
	}
	return &GCS{name: bucketName, client: client, bucket: b, max: maxObject, family: Family}, nil
}

// MaxObjectBytes implements store.Store.
func (g *GCS) MaxObjectBytes() int64 { return g.max }

// Rules implements store.Store.
func (g *GCS) Rules() keys.Rules { return keys.GCS }

// PutIfAbsent implements store.Store.
func (g *GCS) PutIfAbsent(ctx context.Context, key string, body []byte, o store.Options) (store.Outcome, error) {
	sum := md5.Sum(body) //nolint:gosec // see import
	opts := &blob.WriterOptions{
		ContentType:        o.ContentType,
		ContentDisposition: o.ContentDisposition,
		// GCS checks the MD5 of what arrived against this and fails the
		// upload on a mismatch.
		ContentMD5: sum[:],
	}
	// Invariant 1: the precondition makes this a create and never an
	// overwrite of an object whose records were acknowledged.
	// guard: gcs-put-if-absent-not-overwrite tests=^TestConformance_GCS$
	conditionalCreate(opts)
	w, err := g.bucket.NewWriter(ctx, key, opts)
	if err != nil {
		return g.result(ctx, key, body, err)
	}
	if _, err := w.Write(body); err != nil {
		_ = w.Close()
		return g.result(ctx, key, body, err)
	}
	// The object exists when Close returns success.
	if err := w.Close(); err != nil {
		return g.result(ctx, key, body, err)
	}
	return store.Created, nil
}

func conditionalCreate(o *blob.WriterOptions) { o.IfNotExist = true }

func (g *GCS) result(ctx context.Context, key string, body []byte, err error) (store.Outcome, error) {
	if isPrecondition(err) {
		return g.alreadyExists(ctx, key, body)
	}
	return 0, g.classify(err)
}

// classify gives a failure of the store a stable code. Unknown is never
// success.
func (g *GCS) classify(err error) error {
	status := 0
	var ge *googleapi.Error
	if errors.As(err, &ge) {
		status = ge.Code
	}
	return store.FromStatus(g.family, status, err)
}

func isPrecondition(err error) bool {
	if gcerrors.Code(err) == gcerrors.FailedPrecondition {
		return true
	}
	var ge *googleapi.Error
	return errors.As(err, &ge) && ge.Code == http.StatusPreconditionFailed
}

// alreadyExists decides what an existing object under the key means: the
// connector's own earlier attempt, whose response was lost, or a conflict.
//
// Invariant 1: the records are acknowledged only when the object's size and a
// checksum GCS computed at finalize equal the body's. Anything else, including
// a failure to read it back, is not an acknowledgement.
func (g *GCS) alreadyExists(ctx context.Context, key string, body []byte) (store.Outcome, error) {
	attrs, err := g.client.Bucket(g.name).Object(key).Attrs(ctx)
	if err != nil {
		return 0, g.classify(fmt.Errorf("the object already exists and reading it back failed, so it cannot be shown to be this writer's own: %w", err))
	}
	crc := crc32.Checksum(body, crc32.MakeTable(crc32.Castagnoli))
	sum := md5.Sum(body) //nolint:gosec // see import
	// guard: gcs-read-back-before-already-identical tests=^TestConformance_GCS$
	if attrs.Size != int64(len(body)) || attrs.CRC32C != crc || (len(attrs.MD5) != 0 && !bytes.Equal(attrs.MD5, sum[:])) {
		return 0, codes.New(g.family, codes.KeyExists, "the object already exists (key hash %s) with different content (%d bytes, want %d), so it was not overwritten and the records are not acknowledged; "+
			"another writer used the same key", logsafe.KeyHash([]byte(key)), attrs.Size, len(body))
	}
	return store.AlreadyIdentical, nil
}

// Exists implements store.Inspector.
func (g *GCS) Exists(ctx context.Context) (bool, error) {
	_, err := g.client.Bucket(g.name).Attrs(ctx)
	if errors.Is(err, storage.ErrBucketNotExist) {
		return false, nil
	}
	return err == nil, err
}

// Protection implements store.Inspector.
func (g *GCS) Protection(ctx context.Context) (store.Protection, error) {
	a, err := g.client.Bucket(g.name).Attrs(ctx)
	if err != nil {
		return store.Protection{}, err
	}
	p := store.Protection{
		Versioning: a.VersioningEnabled,
		Retention:  a.RetentionPolicy != nil,
	}
	if a.SoftDeletePolicy != nil && a.SoftDeletePolicy.RetentionDuration > 0 {
		p.SoftDelete = true
	}
	return p, nil
}

// HierarchicalNamespace implements store.Inspector.
func (g *GCS) HierarchicalNamespace(ctx context.Context) (bool, error) {
	a, err := g.client.Bucket(g.name).Attrs(ctx)
	if err != nil {
		return false, err
	}
	return a.HierarchicalNamespace != nil && a.HierarchicalNamespace.Enabled, nil
}

// ReadObject implements store.Inspector. The identity is the object's
// generation, which changes whenever the object is rewritten.
func (g *GCS) ReadObject(ctx context.Context, key string) ([]byte, string, error) {
	obj := g.client.Bucket(g.name).Object(key)
	attrs, err := obj.Attrs(ctx)
	if errors.Is(err, storage.ErrObjectNotExist) {
		return nil, "", store.ErrNotFound
	}
	if err != nil {
		return nil, "", err
	}
	r, err := obj.Generation(attrs.Generation).NewReader(ctx)
	if err != nil {
		return nil, "", err
	}
	defer r.Close()
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(r); err != nil {
		return nil, "", err
	}
	return buf.Bytes(), strconv.FormatInt(attrs.Generation, 10), nil
}
