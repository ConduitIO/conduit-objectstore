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

package writer_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-objectstore/keys"
	"github.com/conduitio/conduit-objectstore/store"
)

// fakeStore is an in-memory Store. failAt lists the 0-based indexes of
// PutIfAbsent calls that fail; every other call stores the body.
type fakeStore struct {
	mu      sync.Mutex
	bound   int64
	rules   keys.Rules
	failAt  map[int]error
	outcome store.Outcome // returned on success; default Created
	calls   int
	objects []storedObject
	maxBody int
}

type storedObject struct {
	key  string
	body []byte
}

func newFake() *fakeStore {
	return &fakeStore{bound: 1 << 20, rules: keys.S3, failAt: map[int]error{}}
}

func (f *fakeStore) PutIfAbsent(_ context.Context, key string, body []byte, _ store.Options) (store.Outcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := f.calls
	f.calls++
	if len(body) > f.maxBody {
		f.maxBody = len(body)
	}
	if err := f.failAt[n]; err != nil {
		return 0, err
	}
	f.objects = append(f.objects, storedObject{key: key, body: append([]byte(nil), body...)})
	if f.outcome != 0 {
		return f.outcome, nil
	}
	return store.Created, nil
}

func (f *fakeStore) MaxObjectBytes() int64 { return f.bound }
func (f *fakeStore) Rules() keys.Rules     { return f.rules }

// storedPositions decodes the json objects the fake holds and returns the
// positions of the records in them.
func (f *fakeStore) storedPositions() map[string]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]int{}
	for _, o := range f.objects {
		for _, line := range bytes.Split(bytes.TrimSpace(o.body), []byte("\n")) {
			if len(line) == 0 {
				continue
			}
			var r struct {
				Position string `json:"position"`
			}
			if err := json.Unmarshal(line, &r); err != nil {
				panic(fmt.Sprintf("fake store: not a json object %q: %v", line, err))
			}
			out[r.Position]++
		}
	}
	return out
}

func pos(i int) string { return fmt.Sprintf("p%04d", i) }

// rec builds record i with a payload of the given size, in collection col.
func rec(i int, col string, payloadLen int) opencdc.Record {
	return opencdc.Record{
		Operation: opencdc.OperationCreate,
		Position:  opencdc.Position(pos(i)),
		Key:       opencdc.RawData(fmt.Sprintf("k%d", i)),
		Payload:   opencdc.Change{After: opencdc.RawData(strings.Repeat("x", payloadLen))},
		Metadata:  opencdc.Metadata{opencdc.MetadataCollection: col, "kafka.partition": "0"},
	}
}

func fixedClock() time.Time { return time.Unix(0, 1700000000000000000) }

var errBoom = errors.New("boom")
