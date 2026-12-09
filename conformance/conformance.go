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

// Package conformance is the suite every store.Store must pass against its
// emulator (and, on the scheduled run, against the real service). Emulators are
// the protocol oracle only: a green emulator run does not show the real
// service behaves the same.
package conformance

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/conduitio/conduit-objectstore/codes"
	"github.com/conduitio/conduit-objectstore/store"
)

// Target is a store under test.
type Target struct {
	Store     store.Store
	Inspector store.Inspector
	// IdempotentCreate is whether the store can prove an existing object is
	// this writer's own (a service-computed checksum is present). When false
	// the store must answer KeyExists for identical content: the fail-closed
	// fallback.
	IdempotentCreate bool
	// NewKey returns a key no earlier test used.
	NewKey func() string
}

func randBytes(t testing.TB, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

func ctx(t testing.TB) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	return c
}

func mustRead(t testing.TB, tg Target, key string) []byte {
	t.Helper()
	b, _, err := tg.Inspector.ReadObject(ctx(t), key)
	if err != nil {
		t.Fatalf("ReadObject(%s): %v", key, err)
	}
	return b
}

// Run runs every case.
func Run(t *testing.T, tg Target) {
	t.Run("TestConformance_PutIfAbsent_Created", func(t *testing.T) { created(t, tg) })
	t.Run("TestConformance_PutIfAbsent_DifferentContent", func(t *testing.T) { differentContent(t, tg) })
	t.Run("TestConformance_PutIfAbsent_LostResponse", func(t *testing.T) { lostResponse(t, tg) })
	t.Run("TestConformance_PutIfAbsent_Race", func(t *testing.T) { race(t, tg) })
	t.Run("TestConformance_AbortedUploadLeavesNoObject", func(t *testing.T) { aborted(t, tg) })
	t.Run("TestConformance_LargeObject", func(t *testing.T) { large(t, tg) })
	t.Run("TestConformance_ReadMissing", func(t *testing.T) {
		if _, _, err := tg.Inspector.ReadObject(ctx(t), tg.NewKey()); err != store.ErrNotFound {
			t.Fatalf("err = %v, want store.ErrNotFound", err)
		}
	})
}

func created(t *testing.T, tg Target) {
	key, body := tg.NewKey(), randBytes(t, 1000)
	out, err := tg.Store.PutIfAbsent(ctx(t), key, body, store.Options{ContentType: "application/octet-stream"})
	if err != nil || out != store.Created {
		t.Fatalf("out=%v err=%v", out, err)
	}
	if got := mustRead(t, tg, key); !bytes.Equal(got, body) {
		t.Fatal("stored bytes differ from what was written")
	}
}

// An object that exists with different content is never replaced and never
// acknowledged: the answer is KeyExists, and the object is unchanged.
func differentContent(t *testing.T, tg Target) {
	key := tg.NewKey()
	first, second := randBytes(t, 500), randBytes(t, 700)
	if out, err := tg.Store.PutIfAbsent(ctx(t), key, first, store.Options{}); err != nil || out != store.Created {
		t.Fatalf("first: out=%v err=%v", out, err)
	}
	out, err := tg.Store.PutIfAbsent(ctx(t), key, second, store.Options{})
	if err == nil {
		t.Fatalf("a second create with different content succeeded (outcome %v): the object may have been overwritten", out)
	}
	if !codes.Is(err, codes.KeyExists) {
		t.Fatalf("err = %v, want code key_exists", err)
	}
	// Same size, different content: equal size alone must not be taken as equal.
	same := randBytes(t, len(first))
	if _, err := tg.Store.PutIfAbsent(ctx(t), key, same, store.Options{}); !codes.Is(err, codes.KeyExists) {
		t.Fatalf("same-size different content: err = %v, want key_exists", err)
	}
	if got := mustRead(t, tg, key); !bytes.Equal(got, first) {
		t.Fatal("the first object was overwritten")
	}
}

// The writer's own earlier attempt, whose response was lost, is recognised.
func lostResponse(t *testing.T, tg Target) {
	key, body := tg.NewKey(), randBytes(t, 4096)
	if _, err := tg.Store.PutIfAbsent(ctx(t), key, body, store.Options{}); err != nil {
		t.Fatal(err)
	}
	out, err := tg.Store.PutIfAbsent(ctx(t), key, body, store.Options{})
	if tg.IdempotentCreate {
		if err != nil || out != store.AlreadyIdentical {
			t.Fatalf("out=%v err=%v, want AlreadyIdentical", out, err)
		}
		return
	}
	if !codes.Is(err, codes.KeyExists) {
		t.Fatalf("no service checksum to compare: err = %v, want the fail-closed key_exists", err)
	}
}

// Concurrent creates of one key: exactly one wins, and the object is the
// winner's bytes.
func race(t *testing.T, tg Target) {
	key := tg.NewKey()
	const n = 12
	bodies := make([][]byte, n)
	for i := range bodies {
		bodies[i] = randBytes(t, 2000+i)
	}
	var wg sync.WaitGroup
	outs := make([]store.Outcome, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			outs[i], errs[i] = tg.Store.PutIfAbsent(ctx(t), key, bodies[i], store.Options{})
		}()
	}
	wg.Wait()
	winner := -1
	for i := 0; i < n; i++ {
		switch {
		case errs[i] == nil && outs[i] == store.Created:
			if winner >= 0 {
				t.Fatalf("two creates won: %d and %d", winner, i)
			}
			winner = i
		case codes.Is(errs[i], codes.KeyExists), codes.Is(errs[i], codes.ConditionalConflict):
		default:
			t.Fatalf("writer %d: out=%v err=%v", i, outs[i], errs[i])
		}
	}
	if winner < 0 {
		t.Fatal("no create won")
	}
	if got := mustRead(t, tg, key); !bytes.Equal(got, bodies[winner]) {
		t.Fatal("the object is not the winner's bytes")
	}
}

// A write that is canceled is either complete or absent, never partial.
func aborted(t *testing.T, tg Target) {
	for i := 0; i < 15; i++ {
		key, body := tg.NewKey(), randBytes(t, 6<<20)
		c, cancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(time.Duration(i) * 3 * time.Millisecond)
			cancel()
		}()
		out, err := tg.Store.PutIfAbsent(c, key, body, store.Options{})
		cancel()
		got, _, rerr := tg.Inspector.ReadObject(ctx(t), key)
		switch {
		case err == nil:
			if out != store.Created || rerr != nil || !bytes.Equal(got, body) {
				t.Fatalf("iteration %d: reported stored but the object is not intact (read err %v)", i, rerr)
			}
		case rerr == nil:
			// The request may have committed before the cancel was seen. Then
			// the object must be complete, which is what makes a nack of that
			// batch safe (a redelivery is a duplicate, not a loss).
			if !bytes.Equal(got, body) {
				t.Fatalf("iteration %d: a canceled write left a partial object (%d of %d bytes)", i, len(got), len(body))
			}
		case rerr != store.ErrNotFound:
			t.Fatalf("iteration %d: read err %v", i, rerr)
		}
	}
}

// An object above the multi-chunk threshold of the store's client is stored
// whole.
func large(t *testing.T, tg Target) {
	n := 19 << 20
	if int64(n) > tg.Store.MaxObjectBytes() {
		t.Skip("the store's bound is below the test size")
	}
	key, body := tg.NewKey(), randBytes(t, n)
	out, err := tg.Store.PutIfAbsent(ctx(t), key, body, store.Options{})
	if err != nil || out != store.Created {
		t.Fatalf("out=%v err=%v", out, err)
	}
	if got := mustRead(t, tg, key); !bytes.Equal(got, body) {
		t.Fatalf("stored %d bytes, wrote %d, or the bytes differ", len(got), len(body))
	}
}

// KeyCounter returns a NewKey function with a unique prefix per test run.
func KeyCounter(prefix string) func() string {
	var mu sync.Mutex
	n := 0
	run := time.Now().UnixNano()
	return func() string {
		mu.Lock()
		defer mu.Unlock()
		n++
		return fmt.Sprintf("%s/%d-%d", prefix, run, n)
	}
}
