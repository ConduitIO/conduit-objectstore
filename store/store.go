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

// Package store is the seam between the family's write loop and a backend.
//
// A backend implements Store: one conditional create, the size bound of one
// object, and the key rules. Everything else (formats, partitioning, naming,
// the stored-count rule) is the core's. S3, GCS and Azure are the three
// implementations.
package store

import (
	"context"

	"github.com/conduitio/conduit-objectstore/keys"
)

// Outcome says why a PutIfAbsent succeeded.
type Outcome int

const (
	// Created: this call created the object.
	Created Outcome = iota + 1
	// AlreadyIdentical: an object already existed under the key, and its size
	// and a checksum the service computed equal the body's. The writer's
	// earlier attempt, whose response was lost, did succeed.
	AlreadyIdentical
)

// Options are the per-object metadata a store may set.
type Options struct {
	ContentType        string
	ContentDisposition string
}

// Store is what a backend implements.
//
// PutIfAbsent creates the object atomically or not at all: after it returns,
// the object either exists with exactly body, or this call did not create it.
// It must never replace an existing object.
//
// A nil error means Created or AlreadyIdentical and nothing else. Every other
// answer is an error: codes.KeyExists (an object exists with different
// content, or its checksum cannot be compared), codes.ConditionalConflict
// (transient), codes.ConditionalWritesUnsupported, or a transport or service
// error. The writer acks only on a nil error.
type Store interface {
	PutIfAbsent(ctx context.Context, key string, body []byte, o Options) (Outcome, error)
	// MaxObjectBytes is the hard bound on one object's body. The writer splits
	// an encoded object above it before calling PutIfAbsent.
	MaxObjectBytes() int64
	// Rules are the store's constraints on object keys.
	Rules() keys.Rules
}
