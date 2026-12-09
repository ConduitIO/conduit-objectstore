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

import "errors"

// ErrHNSFlagMissing is wrapped by Inspector.HierarchicalNamespace when the
// service answered successfully and did not carry the namespace flag (Azurite
// does not). It is the only HNS failure the emulator knob may waive: a read
// that failed (403, 5xx, network) never is.
var ErrHNSFlagMissing = errors.New("the service answered without the hierarchical-namespace flag")
