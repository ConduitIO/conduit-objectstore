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

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"

	"github.com/conduitio/conduit-objectstore/codes"
)

// FromStatus gives a store's failure a stable code. status is the HTTP status
// of the answer, or 0 when there was none (a transport failure); err is the
// original error and stays reachable with errors.Is and As.
//
//	429, 5xx (except 501), timeouts, a lost connection  store_unavailable, retryable
//	401, 403                                              store_denied
//	404                                                   bucket_missing
//	501                                                   conditional_writes_unsupported
//	anything else                                         store_error
//
// Unknown is never success: every branch returns an error. A canceled or
// expired context is returned as it is: the caller is shutting down.
func FromStatus(family string, status int, err error) error {
	if err == nil {
		return nil
	}
	var ce *codes.Error
	if errors.As(err, &ce) {
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	retry := func(c codes.Code, msg string) error {
		e := codes.Wrap(family, c, err, "%s", msg)
		e.Retry = true
		return e
	}
	switch {
	case status == http.StatusTooManyRequests, status >= 500 && status != http.StatusNotImplemented:
		return retry(codes.StoreUnavailable, "the store is unavailable or throttling (HTTP "+itoa(status)+"); the batch is not acknowledged and can be retried")
	case status == http.StatusUnauthorized, status == http.StatusForbidden:
		return codes.Wrap(family, codes.StoreDenied, err, "the store refused the credentials or their permissions (HTTP %d); check the credentials and the roles that allow creating objects", status)
	case status == http.StatusNotFound:
		return codes.Wrap(family, codes.BucketMissing, err, "the bucket or container no longer exists (HTTP 404)")
	case status == http.StatusNotImplemented:
		return codes.Wrap(family, codes.ConditionalWritesUnsupported, err, "the store does not support conditional create, so the connector cannot write safely (HTTP 501)")
	case status == 0 && isTransport(err):
		return retry(codes.StoreUnavailable, "the connection to the store failed; the batch is not acknowledged and can be retried")
	}
	return codes.Wrap(family, codes.StoreError, err, "unrecognised answer from the store (HTTP %d); not treated as stored", status)
}

func isTransport(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF)
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [8]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
