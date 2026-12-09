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

package openchecks

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"

	"fmt"

	"github.com/conduitio/conduit-objectstore/codes"
	"github.com/conduitio/conduit-objectstore/keys"
	"github.com/conduitio/conduit-objectstore/store"
)

// fake is an in-memory Target. Every write gets a new identity, as a real
// store assigns one per creation and per rewrite.
type fake struct {
	mu        sync.Mutex
	missing   bool
	prot      store.Protection
	protErr   error
	objects   map[string][]byte
	identity  map[string]string
	n         int
	readError error
	hns       bool
	hnsErr    error
	ident     *store.Identity
}

func newFake() *fake {
	return &fake{prot: store.Protection{Versioning: true}, objects: map[string][]byte{}, identity: map[string]string{}}
}

func (f *fake) PutIfAbsent(_ context.Context, key string, body []byte, _ store.Options) (store.Outcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.objects[key]; ok {
		return 0, codes.New("fam", codes.KeyExists, "exists")
	}
	f.put(key, body)
	return store.Created, nil
}

func (f *fake) put(key string, body []byte) {
	f.n++
	f.objects[key] = append([]byte(nil), body...)
	f.identity[key] = "g" + strconv.Itoa(f.n)
}

func (f *fake) MaxObjectBytes() int64 { return 1 << 20 }
func (f *fake) Rules() keys.Rules     { return keys.GCS }
func (f *fake) Exists(context.Context) (bool, error) {
	return !f.missing, nil
}

func (f *fake) EmulatorIdentity() (store.Identity, bool) {
	if f.ident == nil {
		return store.Identity{}, false
	}
	return *f.ident, true
}

func azurite() *store.Identity {
	return &store.Identity{Account: AzuriteAccount, Key: AzuriteKey, URL: "http://127.0.0.1:10000/devstoreaccount1"}
}

func (f *fake) HierarchicalNamespace(context.Context) (bool, error)  { return f.hns, f.hnsErr }
func (f *fake) Protection(context.Context) (store.Protection, error) { return f.prot, f.protErr }

func (f *fake) ReadObject(_ context.Context, key string) ([]byte, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.readError != nil {
		return nil, "", f.readError
	}
	b, ok := f.objects[key]
	if !ok {
		return nil, "", store.ErrNotFound
	}
	return b, f.identity[key], nil
}

type warnings []string

func (w *warnings) add(s string) { *w = append(*w, s) }

func opts(w *warnings) Options {
	return Options{Family: "fam", Prefix: "pre", Warn: w.add, NewUUID: func() (string, error) { return "uuid-1", nil }}
}

func wantCode(t *testing.T, err error, c codes.Code, wantPrefix string) {
	t.Helper()
	if !codes.Is(err, c) || !strings.HasPrefix(err.Error(), wantPrefix) {
		t.Fatalf("err = %v, want %s (%s...)", err, c, wantPrefix)
	}
}

func TestRun_BucketMissing(t *testing.T) {
	f := newFake()
	f.missing = true
	o := opts(&warnings{})
	o.AllowUnpinned, o.AllowUnprotectedBucket = true, true
	_, err := Run(context.Background(), f, o)
	wantCode(t, err, codes.BucketMissing, "fam.destination.bucket_missing")
}

func TestRun_ProtectionRequired(t *testing.T) {
	var w warnings
	o := opts(&w)
	o.AllowUnpinned = true

	f := newFake()
	f.prot = store.Protection{}
	_, err := Run(context.Background(), f, o)
	wantCode(t, err, codes.BucketUnprotected, "fam.config.bucket_unprotected")

	f.protErr = errors.New("403 forbidden")
	_, err = Run(context.Background(), f, o)
	wantCode(t, err, codes.BucketUnverifiable, "fam.config.bucket_unverifiable")

	// The opt-in passes and warns every time.
	o.AllowUnprotectedBucket = true
	for range 2 {
		if _, err := Run(context.Background(), f, o); err != nil {
			t.Fatal(err)
		}
	}
	n := 0
	for _, s := range w {
		if strings.Contains(s, "allowUnprotectedBucket") {
			n++
		}
	}
	if n != 2 {
		t.Fatalf("the opt-in must warn on every Open, warned %d times", n)
	}

	for name, p := range map[string]store.Protection{"versioning": {Versioning: true}, "soft delete": {SoftDelete: true}, "retention": {Retention: true}} {
		f := newFake()
		f.prot = p
		o := opts(&warnings{})
		o.AllowUnpinned = true
		if _, err := Run(context.Background(), f, o); err != nil {
			t.Errorf("%s must satisfy the check: %v", name, err)
		}
	}
}

func TestRun_HNSRefused(t *testing.T) {
	f := newFake()
	f.hns = true
	f.ident = azurite()
	o := opts(&warnings{})
	o.AllowUnpinned, o.AllowUnprotectedBucket = true, true // no opt-in reaches HNS
	_, err := Run(context.Background(), f, o)
	wantCode(t, err, codes.HNSUnsupported, "fam.config.hns_unsupported")
	o.AssumeFlatNamespace = true // and neither does the emulator knob
	_, err = Run(context.Background(), f, o)
	wantCode(t, err, codes.HNSUnsupported, "fam.config.hns_unsupported")
}

// The namespace type that cannot be read is its own refusal, and
// allowUnprotectedBucket does not waive it (D10), including when the protection
// read fails too (a container SAS cannot read service properties).
func TestRun_HNSUnverifiable(t *testing.T) {
	f := newFake()
	f.hnsErr = errors.New("403 AuthorizationFailure")
	f.protErr = errors.New("403 AuthorizationFailure")
	o := opts(&warnings{})
	o.AllowUnpinned, o.AllowUnprotectedBucket = true, true
	_, err := Run(context.Background(), f, o)
	wantCode(t, err, codes.HNSUnverifiable, "fam.config.hns_unverifiable")

	// Protection readable, namespace not: still refused.
	f.protErr = nil
	_, err = Run(context.Background(), f, o)
	wantCode(t, err, codes.HNSUnverifiable, "fam.config.hns_unverifiable")

	// The emulator knob is separate, loud, and warns on every Open.
	var w warnings
	f.ident = azurite()
	o2 := opts(&w)
	o2.AllowUnpinned, o2.AllowUnprotectedBucket, o2.AssumeFlatNamespace = true, true, true
	f.protErr = errors.New("403")
	f.hnsErr = fmt.Errorf("account info: %w", store.ErrHNSFlagMissing)
	if _, err := Run(context.Background(), f, o2); err != nil {
		t.Fatalf("the emulator knob must open: %v", err)
	}
	found := false
	for _, m := range w {
		found = found || strings.Contains(m, "assumeFlatNamespace")
	}
	if !found {
		t.Fatalf("the knob must warn: %v", w)
	}
}

// createPin left on with an expected pin must not defeat case 3: a deleted and
// recreated, empty bucket has no pin and is refused, and no new pin is written.
func TestRun_CreatePinDoesNotHideARecreatedBucket(t *testing.T) {
	f := newFake() // a fresh, empty bucket
	o := opts(&warnings{})
	o.CreatePin = true
	o.ExpectedPin = "uuid-1.g7"
	_, err := Run(context.Background(), f, o)
	wantCode(t, err, codes.BucketReplaced, "fam.destination.bucket_replaced")
	if _, ok := f.objects[PinKey("pre")]; ok {
		t.Fatal("createPin wrote a pin into a bucket that failed the comparison")
	}
}

func TestRun_PinMalformed(t *testing.T) {
	for _, bad := range []string{"nodot", "uuid.", ".identity"} {
		o := opts(&warnings{})
		o.ExpectedPin = bad
		_, err := Run(context.Background(), newFake(), o)
		wantCode(t, err, codes.PinMalformed, "fam.config.pin_malformed")
	}
}

func TestRun_PinRequired(t *testing.T) {
	f := newFake()
	var w warnings
	o := opts(&w)
	_, err := Run(context.Background(), f, o)
	wantCode(t, err, codes.StoreUnpinned, "fam.config.store_unpinned")
	o.AllowUnpinned = true
	if _, err := Run(context.Background(), f, o); err != nil {
		t.Fatal(err)
	}
	if len(w) != 1 || !strings.Contains(w[0], "allowUnpinned") {
		t.Fatalf("the opt-in must warn: %v", w)
	}
}

// createPin on the first run writes the pin, logs the value to set, and never
// overwrites an existing one.
func TestRun_CreatePinAndLaterOpen(t *testing.T) {
	f := newFake()
	var w warnings
	o := opts(&w)
	o.CreatePin = true
	res, err := Run(context.Background(), f, o)
	if err != nil || res.Pin == "" || !strings.HasPrefix(res.Pin, "uuid-1.") {
		t.Fatalf("res=%+v err=%v", res, err)
	}
	if len(w) != 1 || !strings.Contains(w[0], res.Pin) {
		t.Fatalf("the logged value must be the one to set: %v", w)
	}

	// Later Open with the pin set: passes.
	o2 := opts(&warnings{})
	o2.ExpectedPin = res.Pin
	if r2, err := Run(context.Background(), f, o2); err != nil || r2.Pin != res.Pin {
		t.Fatalf("r=%+v err=%v", r2, err)
	}

	// createPin on a store that has a pin does not overwrite it, and without
	// the expected pin it is refused.
	o3 := opts(&warnings{})
	o3.CreatePin = true
	o3.NewUUID = func() (string, error) { return "uuid-2", nil }
	_, err = Run(context.Background(), f, o3)
	wantCode(t, err, codes.StoreUnpinned, "fam.config.store_unpinned")
	if got := string(f.objects[PinKey("pre")]); got != "uuid-1" {
		t.Fatalf("createPin overwrote the pin: %q", got)
	}
}

// A bucket deleted and recreated has no pin object (case 3).
func TestRun_PinObjectMissingIsBucketReplaced(t *testing.T) {
	f := newFake()
	o := opts(&warnings{})
	o.ExpectedPin = "uuid-1.g1"
	_, err := Run(context.Background(), f, o)
	wantCode(t, err, codes.BucketReplaced, "fam.destination.bucket_replaced")
}

// A pin with another UUID is another bucket's pin.
func TestRun_PinUUID(t *testing.T) {
	f := newFake()
	f.put(PinKey("pre"), []byte("someone-else"))
	o := opts(&warnings{})
	o.ExpectedPin = "uuid-1." + f.identity[PinKey("pre")]
	_, err := Run(context.Background(), f, o)
	wantCode(t, err, codes.BucketReplaced, "fam.destination.bucket_replaced")
}

// The pin's UUID matches and its identity differs: the objects were rewritten
// (a copy-based restore), case 17.
func TestRun_PinIdentity(t *testing.T) {
	f := newFake()
	o := opts(&warnings{})
	o.CreatePin = true
	res, err := Run(context.Background(), f, o)
	if err != nil {
		t.Fatal(err)
	}
	f.put(PinKey("pre"), []byte("uuid-1")) // restored: same content, new identity
	o2 := opts(&warnings{})
	o2.ExpectedPin = res.Pin
	_, err = Run(context.Background(), f, o2)
	wantCode(t, err, codes.StoreRestoredSuspected, "fam.destination.store_restored_suspected")
	if !strings.Contains(err.Error(), "uuid-1.g") {
		t.Fatalf("the error must name the value to set after an intended restore: %v", err)
	}
}

func TestRun_PinUnreadable(t *testing.T) {
	f := newFake()
	f.readError = errors.New("403")
	o := opts(&warnings{})
	o.ExpectedPin = "uuid-1.g1"
	_, err := Run(context.Background(), f, o)
	wantCode(t, err, codes.PinUnreadable, "fam.config.pin_unreadable")
}

// The emulator knob is judged on the identity of the client that makes the
// requests (the store itself), not on parameters beside it.
func TestRun_EmulatorKnobIsGated(t *testing.T) {
	for name, tc := range map[string]struct {
		id *store.Identity
		ok bool
	}{
		"azurite on 127.0.0.1":      {&store.Identity{Account: AzuriteAccount, Key: AzuriteKey, URL: "http://127.0.0.1:10000/devstoreaccount1"}, true},
		"azurite on localhost":      {&store.Identity{Account: AzuriteAccount, Key: AzuriteKey, URL: "http://localhost:10000/devstoreaccount1"}, true},
		"azurite on ::1":            {&store.Identity{Account: AzuriteAccount, Key: AzuriteKey, URL: "http://[::1]:10000/devstoreaccount1"}, true},
		"azurite on a service name": {&store.Identity{Account: AzuriteAccount, Key: AzuriteKey, URL: "http://azurite:10000/devstoreaccount1"}, false},
		"real account":              {&store.Identity{Account: "contosolake", Key: "realkey==", URL: "https://contosolake.privatelink.blob.core.windows.net/c"}, false},
		"real account on loopback":  {&store.Identity{Account: "contosolake", Key: "realkey==", URL: "http://127.0.0.1:10000/contosolake"}, false},
		"azurite name, real key":    {&store.Identity{Account: AzuriteAccount, Key: "a-real-key", URL: "http://127.0.0.1:10000/devstoreaccount1"}, false},
		"azurite, public host":      {&store.Identity{Account: AzuriteAccount, Key: AzuriteKey, URL: "https://example.com/devstoreaccount1"}, false},
		"lookalike host":            {&store.Identity{Account: AzuriteAccount, Key: AzuriteKey, URL: "http://127.0.0.1.evil.example/devstoreaccount1"}, false},
		"no shared key (SAS)":       {nil, false},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFake()
			f.hnsErr = fmt.Errorf("account info: %w", store.ErrHNSFlagMissing)
			f.ident = tc.id
			o := opts(&warnings{})
			o.AllowUnpinned, o.AllowUnprotectedBucket, o.AssumeFlatNamespace = true, true, true
			_, err := Run(context.Background(), f, o)
			if tc.ok {
				if err != nil {
					t.Fatalf("the emulator must open: %v", err)
				}
				return
			}
			wantCode(t, err, codes.EmulatorKnobRefused, "fam.config.emulator_knob_refused")
		})
	}
}

// Only the account is wrong: right key, loopback, wrong account. This test is
// the proof that the account check is needed: without it the knob would be
// honoured.
func TestRun_EmulatorKnobWrongAccount(t *testing.T) {
	f := newFake()
	f.hnsErr = fmt.Errorf("account info: %w", store.ErrHNSFlagMissing)
	f.ident = &store.Identity{Account: "contosolake", Key: AzuriteKey, URL: "http://127.0.0.1:10000/contosolake"}
	o := opts(&warnings{})
	o.AllowUnpinned, o.AllowUnprotectedBucket, o.AssumeFlatNamespace = true, true, true
	_, err := Run(context.Background(), f, o)
	wantCode(t, err, codes.EmulatorKnobRefused, "fam.config.emulator_knob_refused")
}

// Azurite's identity but the namespace read FAILED (403, 5xx, network): the
// knob waives only a successful answer without the flag.
func TestRun_EmulatorKnobWaivesOnlyAMissingFlag(t *testing.T) {
	for name, herr := range map[string]error{
		"403":     errors.New("403 AuthorizationFailure"),
		"500":     errors.New("500 InternalError"),
		"network": errors.New("connection reset"),
	} {
		t.Run(name, func(t *testing.T) {
			f := newFake()
			f.hnsErr = herr
			f.ident = azurite()
			o := opts(&warnings{})
			o.AllowUnpinned, o.AllowUnprotectedBucket, o.AssumeFlatNamespace = true, true, true
			_, err := Run(context.Background(), f, o)
			wantCode(t, err, codes.HNSUnverifiable, "fam.config.hns_unverifiable")
		})
	}
}
