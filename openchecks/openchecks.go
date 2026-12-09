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

// Package openchecks is the fail-closed check of a store at Open. The
// connector keeps no state, so the store itself has to be shown safe before the
// first write:
//
//   - the bucket exists (it is never created);
//   - it is not a hierarchical-namespace bucket, and the namespace type can be
//     read (no evidence that conditional create is honoured there; no opt-in
//     waives it);
//   - deletion is recoverable (versioning, soft delete or retention), or the
//     operator opted out loudly;
//   - it is the bucket the pipeline wrote to: a pin object, created once by
//     conditional create, whose content and object identity the operator writes
//     into the config. A recreated bucket and a copy-based restore fail Open.
//
// Every refusal is a coded error that names the setting and the fix. Every
// unsafe path is a loudly named opt-in and logs at warn on every Open.
//
// What this does not give (stated, not assumed): versioning, soft delete and
// retention make a delete recoverable within their window; they do not prevent
// it and do not tell the connector it happened. A purge of versions, a deletion
// past retention, and a restore that preserves the pin object's identity are
// not detected (cases 13 and 17 residuals, accepted for beta only by DeVaris on
// 2026-12-08; GA is blocked on a fix).
package openchecks

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"net/url"
	"path"
	"strings"

	"github.com/conduitio/conduit-objectstore/codes"
	"github.com/conduitio/conduit-objectstore/store"
)

// PinKey is the pin object's key under prefix. The underscore keeps it out of
// Hive-style partition discovery and Spark.
func PinKey(prefix string) string { return path.Join(prefix, "_conduit", "pin") }

// Target is the store under check.
type Target interface {
	store.Store
	store.Inspector
}

// Options are the Open settings the checks read.
type Options struct {
	// Family names the connector in codes ("gcs", "azure").
	Family string
	// Prefix is the connector's key prefix; the pin lives under it.
	Prefix string
	// AllowUnprotectedBucket skips the protection check (loud opt-in).
	AllowUnprotectedBucket bool
	// ExpectedPin is "<uuid>.<identity>" from an earlier run.
	ExpectedPin string
	// CreatePin writes the pin if it does not exist (first run only).
	CreatePin bool
	// AllowUnpinned runs without a pin (loud opt-in): cases 3 and 17 then have
	// no detector.
	AllowUnpinned bool
	// AssumeFlatNamespace runs although the namespace type cannot be read. It
	// exists for emulators, which do not report it; it is not an opt-out of
	// the hierarchical-namespace refusal (a bucket that says it has one is
	// still refused) and it logs a warning on every Open. It is honoured only
	// when the store itself (store.EmulatorIdentifier: the client that makes
	// the requests) was built from the Azurite development account and key and
	// its URL is loopback (127.0.0.0/8, ::1, localhost); there is no list of
	// extra hosts. Anything else is refused with emulator_knob_refused.
	AssumeFlatNamespace bool
	// Warn logs a warning; each opt-in logs through it on every Open.
	Warn func(msg string)
	// NewUUID returns a random UUID; default crypto/rand.
	NewUUID func() (string, error)
}

// Result is what Run learned.
type Result struct {
	// Pin is "<uuid>.<identity>" of the pin object, empty when unpinned.
	Pin string
	// Protection is what the store reported, when it could be read.
	Protection store.Protection
}

// Run runs the checks in order and returns the first refusal.
//
//nolint:gocyclo // one flat sequence of checks; each is a guard that reads best next to its refusal
func Run(ctx context.Context, t Target, o Options) (Result, error) {
	var res Result
	warn := o.Warn
	if warn == nil {
		warn = func(string) {}
	}
	fam := o.Family

	// The emulator knob is checked before the store is touched: a real account
	// that sets it is refused without a single request.
	// guard: emulator-knob-gated tests=^TestRun_EmulatorKnobIsGated$
	if err := checkEmulatorKnob(t, o); err != nil {
		return res, err
	}
	exists, err := t.Exists(ctx)
	if err != nil {
		return res, fmt.Errorf("checking that the bucket exists: %w", err)
	}
	// Never created: a bucket that is missing is a bucket someone deleted.
	// guard: bucket-missing-refused tests=^TestRun_BucketMissing$
	if !exists {
		return res, codes.New(fam, codes.BucketMissing, "the bucket does not exist; the connector never creates it. Create it (with versioning or soft delete) or fix the bucket setting")
	}

	// The namespace type is read on its own, before protection and whatever
	// the protection check says or is waived: allowUnprotectedBucket is named
	// for a different risk and must not reach this refusal (D10). A flag that
	// cannot be read is a refusal, not "flat".
	hns, herr := t.HierarchicalNamespace(ctx)
	// The knob waives only a successful read that omits the flag. A read that
	// failed (403, 5xx, network) says nothing about the namespace and stays
	// refused.
	waived := o.AssumeFlatNamespace && errors.Is(herr, store.ErrHNSFlagMissing)
	// guard: hns-unverifiable-refused tests=^TestRun_HNSUnverifiable$
	if herr != nil && !waived {
		return res, codes.NewConfig(fam, codes.HNSUnverifiable, "whether the bucket has a hierarchical namespace cannot be read (%v), and a conditional create is not shown to be honoured there, so the connector cannot write safely. "+
			"Grant the permission that reads it. (allowUnprotectedBucket does not waive this check.)", herr)
	}
	if herr != nil { // waived
		warn("store.assumeFlatNamespace is set: the namespace type is not verified; for emulators only")
	}
	// guard: hns-refused tests=^TestRun_HNSRefused$
	if herr == nil && hns {
		return res, codes.NewConfig(fam, codes.HNSUnsupported, "the bucket has a hierarchical namespace, where there is no evidence that a conditional create is honoured, so the connector cannot write safely; use a bucket without it")
	}

	prot, perr := t.Protection(ctx)
	res.Protection = prot
	// Invariant 6 and 1: a bucket whose protection cannot be read, or that has
	// none, is not shown to survive a delete or an overwrite of acknowledged
	// data.
	// guard: protection-check-at-open tests=^TestRun_ProtectionRequired$
	if perr != nil || !prot.Protected() {
		switch {
		case o.AllowUnprotectedBucket:
			warn("allowUnprotectedBucket is set: a delete or overwrite of acknowledged objects is not recoverable from this bucket")
		case perr != nil:
			return res, codes.NewConfig(fam, codes.BucketUnverifiable, "the bucket's protection cannot be shown with these credentials (%v). "+
				"Grant the permission that reads it, or set allowUnprotectedBucket: true to run without the check", perr)
		default:
			return res, codes.NewConfig(fam, codes.BucketUnprotected, "the bucket has no versioning, soft delete or retention policy, so a deleted or overwritten object cannot be recovered. "+
				"Enable one of them, or set allowUnprotectedBucket: true to accept the risk")
		}
	}

	pk := PinKey(o.Prefix)
	// createPin is for the first run. With an expected pin the store is
	// compared with it and never given a new one: a recreated, empty bucket
	// must fail as bucket_replaced, not receive a fresh pin that matches
	// nothing (case 3).
	createPin := o.CreatePin
	// guard: expected-pin-beats-create tests=^TestRun_CreatePinDoesNotHideARecreatedBucket$
	if o.ExpectedPin != "" {
		createPin = false
	}
	if createPin {
		uuid, err := newUUID(o)
		if err != nil {
			return res, err
		}
		out, perr := t.PutIfAbsent(ctx, pk, []byte(uuid), store.Options{ContentType: "text/plain"})
		switch {
		case perr == nil && out == store.Created:
			_, id, rerr := t.ReadObject(ctx, pk)
			if rerr != nil {
				return res, codes.NewConfig(fam, codes.PinUnreadable, "the pin was created but cannot be read back: %v", rerr)
			}
			res.Pin = uuid + "." + id
			warn(fmt.Sprintf("created the store pin; set store.expectedPin to %s and remove store.createPin", res.Pin))
			return res, nil
		case perr == nil || codes.Is(perr, codes.KeyExists):
			// It exists: compare like any pin; createPin never overwrites.
		default:
			return res, fmt.Errorf("creating the store pin: %w", perr)
		}
	}

	// guard: store-pin-required tests=^TestRun_PinRequired$
	if o.ExpectedPin == "" {
		if !o.AllowUnpinned {
			return res, codes.NewConfig(fam, codes.StoreUnpinned, "store.expectedPin is not set, so a bucket that was deleted and recreated, or restored, would be written to as if nothing happened. "+
				"On the first run set store.createPin: true and copy the logged value into store.expectedPin; or set store.allowUnpinned: true to run without the check")
		}
		warn("store.allowUnpinned is set: a recreated or restored bucket will not be detected")
		return res, nil
	}

	wantUUID, wantID, ok := strings.Cut(o.ExpectedPin, ".")
	if !ok || wantUUID == "" || wantID == "" {
		return res, codes.NewConfig(fam, codes.PinMalformed, "store.expectedPin %q is not <uuid>.<identity>; copy the value logged by the first run with store.createPin", o.ExpectedPin)
	}
	body, id, err := t.ReadObject(ctx, pk)
	if errors.Is(err, store.ErrNotFound) {
		return res, codes.New(fam, codes.BucketReplaced, "the pin object %s does not exist, so this is not the bucket the pipeline wrote to (deleted and recreated?). "+
			"If that was intended, set store.createPin: true and a new store.expectedPin", pk)
	}
	if err != nil {
		return res, codes.NewConfig(fam, codes.PinUnreadable, "the pin object %s cannot be read: %v", pk, err)
	}
	// guard: pin-uuid-checked tests=^TestRun_PinUUID$
	if strings.TrimSpace(string(body)) != wantUUID {
		return res, codes.New(fam, codes.BucketReplaced, "the pin object %s holds a different UUID than store.expectedPin, so this is not the bucket the pipeline wrote to", pk)
	}
	// Case 17: a restore or migration rewrites objects, so the identity differs
	// while the UUID matches.
	// guard: pin-identity-checked tests=^TestRun_PinIdentity$
	if id != wantID {
		return res, codes.New(fam, codes.StoreRestoredSuspected, "the pin object %s has the expected UUID but a different object identity: it was rewritten, which a copy-based restore or a bucket migration does. "+
			"If the restore or migration was intended, set store.expectedPin to %s", pk, strings.TrimSpace(string(body))+"."+id)
	}
	res.Pin = o.ExpectedPin
	return res, nil
}

// AzuriteAccount is the well-known development account of the Azurite emulator.
const AzuriteAccount = "devstoreaccount1"

// AzuriteKey is Azurite's well-known development account key (public in its
// documentation). The emulator gate requires it, so the knob cannot be used
// with any real account's key.
const AzuriteKey = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="

// checkEmulatorKnob refuses AssumeFlatNamespace unless the store's own client
// is the Azurite development account on a loopback URL. The identity comes
// from the store, not from parameters beside it, so a connector cannot show
// one account to the gate and authenticate as another.
func checkEmulatorKnob(t Target, o Options) error {
	if !o.AssumeFlatNamespace {
		return nil
	}
	if ei, ok := t.(store.EmulatorIdentifier); ok {
		if id, ok := ei.EmulatorIdentity(); ok {
			// guard: emulator-account-checked tests=^TestRun_EmulatorKnobWrongAccount$
			if id.Account != AzuriteAccount {
				return knobRefused(o.Family, "the account is not "+AzuriteAccount)
			}
			// guard: emulator-key-checked tests=^TestRun_EmulatorKnobIsGated$
			if id.Key != AzuriteKey {
				return knobRefused(o.Family, "the key is not Azurite's development key")
			}
			// guard: emulator-loopback-checked tests=^TestRun_EmulatorKnobIsGated$
			if !loopbackURL(id.URL) {
				return knobRefused(o.Family, "the endpoint is not a loopback address")
			}
			return nil
		}
	}
	return knobRefused(o.Family, "the store was not built from a shared key")
}

func knobRefused(family, why string) error {
	return codes.NewConfig(family, codes.EmulatorKnobRefused, "store.assumeFlatNamespace is for emulators: it is honoured only for the Azurite development account (%q, with its development key) on a loopback endpoint (127.0.0.0/8, ::1, localhost): %s. "+
		"Remove it and grant the permission that reads the namespace flag", AzuriteAccount, why)
}

func loopbackURL(endpoint string) bool {
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" {
		return false
	}
	h := strings.ToLower(u.Hostname())
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

func newUUID(o Options) (string, error) {
	if o.NewUUID != nil {
		return o.NewUUID()
	}
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:]), nil
}
