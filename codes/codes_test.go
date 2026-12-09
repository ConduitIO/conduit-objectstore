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

package codes

import (
	"errors"
	"fmt"
	"testing"
)

func TestError(t *testing.T) {
	cause := errors.New("boom")
	err := Wrap("gcs", KeyExists, cause, "object %d", 3)
	if got, want := err.Error(), "gcs.destination.key_exists: object 3: boom"; got != want {
		t.Fatalf("got %q want %q", got, want)
	}
	if !Is(err, KeyExists) || Is(err, KeyInvalid) || !errors.Is(err, cause) {
		t.Fatal("errors.Is must match the code and the cause only")
	}
	if c, ok := CodeOf(err); !ok || c != KeyExists {
		t.Fatalf("CodeOf = %q, %v", c, ok)
	}
	// Is sees through wrapping by other errors.
	if outer := fmt.Errorf("outer: %w", err); !Is(outer, KeyExists) {
		t.Fatal("Is must walk the chain")
	}
	if got := New("", NullValue, "").Error(); got != "objectstore.destination.null_value" {
		t.Fatalf("default family: %q", got)
	}
}
