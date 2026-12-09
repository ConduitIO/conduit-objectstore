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

// Package codes holds the stable error codes of the object-storage family.
//
// A code is machine-readable: it starts the message of every user-facing
// error as "<family>.destination.<code>", for example
// "gcs.destination.key_exists", so logs, DLQ records and agents can match on
// it without parsing prose. The family names the connector ("s3", "gcs",
// "azure"); the code names the condition and is the same in every family.
package codes

import (
	"errors"
	"fmt"
)

// Code is a stable error code without its family prefix. Match an error
// against it with Is.
type Code string

// The codes of the family. Changing the text of one is a breaking change.
const (
	// NullValue: format bytearray got a record without a payload (a delete or
	// a Kafka tombstone).
	NullValue Code = "null_value"
	// InvalidUTF8: format json got bytes that are not valid UTF-8, which a
	// JSON string cannot hold without replacing them.
	InvalidUTF8 Code = "invalid_utf8"
	// PartitionValue: a record lacks the value its partitioner needs.
	PartitionValue Code = "partition_value"
	// PartitionerConfig: the partitioner configuration is invalid.
	PartitionerConfig Code = "partitioner_config"
	// KeyExists: an object with the key exists and is not provably this
	// writer's own earlier write. The records are not acknowledged.
	KeyExists Code = "key_exists"
	// ConditionalConflict: the store refused the conditional create because a
	// conflicting operation on the key was in progress. Transient.
	ConditionalConflict Code = "conditional_conflict"
	// ConditionalWritesUnsupported: the store does not honour a conditional
	// create, so the connector cannot write safely.
	ConditionalWritesUnsupported Code = "conditional_writes_unsupported"
	// KeyInvalid: the object key violates the store's naming rules. The
	// record fails; the key is never rewritten.
	KeyInvalid Code = "key_invalid"
	// SchemaMissing: format parquet with layout typed got a record without an
	// attached schema. Never written as strings (invariant 6).
	SchemaMissing Code = "schema_missing"
	// SchemaUnsupported: the record's schema has a type the typed layout
	// refuses (a union other than [null, T], a map with non-string keys, a
	// recursive type, duration). No silent stringification.
	SchemaUnsupported Code = "schema_unsupported"
	// SchemaViolation: a value does not fit the declared type or a field is
	// not in the schema. Never coerced, clamped or truncated (invariant 6).
	SchemaViolation Code = "schema_violation"
	// ReservedColumn: a payload field name starts with _conduit_.
	ReservedColumn Code = "reserved_column"
	// BucketMissing: the bucket or container does not exist. Connectors never
	// create it.
	BucketMissing Code = "bucket_missing"
	// BucketReplaced: the store pin is missing or its UUID differs, so the
	// bucket or container is not the one the pipeline wrote to (case 3).
	BucketReplaced Code = "bucket_replaced"
	// StoreRestoredSuspected: the pin's UUID matches but its object identity
	// differs, so the objects were rewritten (a copy-based restore, case 17).
	StoreRestoredSuspected Code = "store_restored_suspected"
	// StoreUnavailable: the store did not answer or answered with a server
	// error or throttling (5xx, 429, timeout, connection lost). The write is not
	// acknowledged; retrying is safe because every object has a unique key.
	// Retryable.
	StoreUnavailable Code = "store_unavailable"
	// StoreDenied: the store refused the credentials or their permissions
	// (401, 403). Not retryable until the credentials or permissions change.
	StoreDenied Code = "store_denied"
	// StoreError: an answer the connector does not recognise. Unknown is never
	// treated as success. Not retryable.
	StoreError Code = "store_error"
	// PinMalformed: store.expectedPin is not "<uuid>.<identity>". Config area.
	PinMalformed Code = "pin_malformed"
	// EmulatorKnobRefused: an emulator-only setting was set for something that
	// is not the Azurite development account on a loopback or allowed host.
	// Config area.
	EmulatorKnobRefused Code = "emulator_knob_refused"
	// HNSUnverifiable: whether the bucket or account has a hierarchical
	// namespace cannot be read. It is not waived by allowUnprotectedBucket
	// (D10). Config area.
	HNSUnverifiable Code = "hns_unverifiable"
	// BucketUnprotected: the bucket has no versioning, soft delete or
	// retention, so a delete or overwrite of acknowledged data is not
	// recoverable (case 13). Config area.
	BucketUnprotected Code = "bucket_unprotected"
	// BucketUnverifiable: the credentials cannot read the protection state, so
	// the check cannot be evaluated. Config area.
	BucketUnverifiable Code = "bucket_unverifiable"
	// HNSUnsupported: the bucket or account has a hierarchical namespace,
	// where conditional create is not shown to be honoured. Config area.
	HNSUnsupported Code = "hns_unsupported"
	// StoreUnpinned: no store.expectedPin is configured. Config area.
	StoreUnpinned Code = "store_unpinned"
	// PinUnreadable: the pin object cannot be read. Config area.
	PinUnreadable Code = "pin_unreadable"
	// AmbientCredentialsUnsupported: the configuration would use a credential
	// or endpoint found in the process environment or on the host. Config area.
	AmbientCredentialsUnsupported Code = "ambient_credentials_unsupported" //nolint:gosec // a code name, not a credential
	// RecordTooLarge: one record's encoded object exceeds the store's bound
	// on its own.
	RecordTooLarge Code = "record_too_large"
)

// Error is an error with a stable code. Its message is
// "<family>.destination.<code>: <msg>".
type Error struct {
	// Area is "destination" (the default) or "config".
	Area   string
	Family string
	Code   Code
	Msg    string
	Err    error
	// Retry says the operation can be retried unchanged: the failure was
	// transient and nothing was stored.
	Retry bool
}

// New returns an Error. family "" means "objectstore".
func New(family string, c Code, format string, args ...any) *Error {
	return &Error{Family: family, Code: c, Msg: fmt.Sprintf(format, args...)}
}

// Wrap returns an Error that also unwraps to err.
func Wrap(family string, c Code, err error, format string, args ...any) *Error {
	e := New(family, c, format, args...)
	e.Err = err
	return e
}

// Prefix returns "<family>.destination.<code>".
func (c Code) Prefix(family string) string { return c.prefix(family, "destination") }

func (c Code) prefix(family, area string) string {
	if family == "" {
		family = DefaultFamily
	}
	if area == "" {
		area = "destination"
	}
	return family + "." + area + "." + string(c)
}

// NewConfig returns an Error in the config area, "<family>.config.<code>", for
// a refusal at Open that names a setting and its fix.
func NewConfig(family string, c Code, format string, args ...any) *Error {
	e := New(family, c, format, args...)
	e.Area = "config"
	return e
}

// DefaultFamily is used when a component is not given a family name.
const DefaultFamily = "objectstore"

// Error returns "<family>.destination.<code>: <msg>: <cause>".
func (e *Error) Error() string {
	s := e.Code.prefix(e.Family, e.Area)
	if e.Msg != "" {
		s += ": " + e.Msg
	}
	if e.Err != nil {
		s += ": " + e.Err.Error()
	}
	return s
}

// Unwrap returns the wrapped error, if any.
func (e *Error) Unwrap() error { return e.Err }

// Is reports whether any error in err's chain is an *Error with code c.
func Is(err error, c Code) bool {
	for err != nil {
		if e, ok := err.(*Error); ok && e.Code == c { //nolint:errorlint // walking the chain by hand
			return true
		}
		switch x := err.(type) { //nolint:errorlint // walking the chain by hand
		case interface{ Unwrap() error }:
			err = x.Unwrap()
		case interface{ Unwrap() []error }:
			for _, e := range x.Unwrap() {
				if Is(e, c) {
					return true
				}
			}
			return false
		default:
			return false
		}
	}
	return false
}

// Retryable reports whether err carries a code that marks the failure as
// transient (store_unavailable, conditional_conflict): the batch was not
// acknowledged and can be written again. Every other error, and every error
// without a code, is not retryable.
func Retryable(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Retry
}

// CodeOf returns the code of the first *Error in err's chain.
func CodeOf(err error) (Code, bool) {
	var e *Error
	if errors.As(err, &e) {
		return e.Code, true
	}
	return "", false
}
