// Copyright 2025 Google LLC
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

package gdc

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func TestRetryingDialContext_RetriesTransientErrors(t *testing.T) {
	c1, c2 := net.Pipe()
	defer func() {
		_ = c1.Close()
		_ = c2.Close()
	}()

	attempts := 0
	var sleeps []time.Duration
	dial := newRetryingDialContext(
		func(_ context.Context, _, _ string) (net.Conn, error) {
			attempts++
			if attempts < 3 {
				return nil, errors.New("dial tcp: lookup example.invalid: i/o timeout")
			}
			return c1, nil
		},
		3,
		10*time.Millisecond,
		func(_ context.Context, d time.Duration) error {
			sleeps = append(sleeps, d)
			return nil
		},
	)

	conn, err := dial(context.Background(), "tcp", "example.invalid:443")
	if err != nil {
		t.Fatalf("expected dial to succeed on attempt 3, got err: %v", err)
	}
	if conn != c1 {
		t.Fatalf("expected returned connection to match dialFn result")
	}
	if attempts != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts)
	}
	if len(sleeps) != 2 || sleeps[0] != 10*time.Millisecond || sleeps[1] != 20*time.Millisecond {
		t.Fatalf("unexpected backoff sleeps: %v", sleeps)
	}
}

func TestRetryingDialContext_StopsOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	attempts := 0
	dialErr := errors.New("dns timeout")

	dial := newRetryingDialContext(
		func(_ context.Context, _, _ string) (net.Conn, error) {
			attempts++
			cancel()
			return nil, dialErr
		},
		3,
		10*time.Millisecond,
		func(_ context.Context, _ time.Duration) error {
			t.Fatal("sleep should not be called when context is canceled")
			return nil
		},
	)

	_, err := dial(ctx, "tcp", "example.invalid:443")
	if !errors.Is(err, dialErr) {
		t.Fatalf("expected %v, got %v", dialErr, err)
	}
	if attempts != 1 {
		t.Fatalf("expected 1 attempt after cancel, got %d", attempts)
	}
}

func TestRetryingDialContext_ExhaustsAttempts(t *testing.T) {
	attempts := 0
	dialErr := errors.New("persistent timeout")

	dial := newRetryingDialContext(
		func(_ context.Context, _, _ string) (net.Conn, error) {
			attempts++
			return nil, dialErr
		},
		3,
		10*time.Millisecond,
		func(_ context.Context, _ time.Duration) error { return nil },
	)

	_, err := dial(context.Background(), "tcp", "example.invalid:443")
	if !errors.Is(err, dialErr) {
		t.Fatalf("expected %v, got %v", dialErr, err)
	}
	if attempts != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts)
	}
}
