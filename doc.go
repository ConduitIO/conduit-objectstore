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

// Package objectstore is the shared core of the object-storage destination
// connectors (S3, GCS, Azure Blob): formats, partitioners, object naming, and
// the batch-to-object write loop that decides how many records a Write may
// report as stored.
//
// The packages:
//
//   - codes: stable error codes, "<family>.destination.<code>".
//   - format: json, bytearray and parquet encoders and the per-record checks.
//   - partitioner: the directory a record is written under.
//   - keys: object names and the per-store key rules.
//   - store: the Store interface a backend implements and its error taxonomy.
//   - writer: groups a batch into objects, stores them, and returns the count
//     of records that are durably stored (the ack logic of every connector).
//
// Invariants this module enforces for every connector built on it:
//
//  1. A record is reported as stored only when the object holding it was
//     created (or proven identical) by a conditional create. The count is
//     the minimum index of a record that is not stored.
//  3. A record is never dropped without being delivered or refused with a
//     coded error: refused records and every record after them are nacked.
//  6. A format never silently changes a record: it stores it as it is or
//     refuses it with a code.
//
// The module keeps no position and no state (invariants 2 and 5 do not apply to
// the destination).
package objectstore
