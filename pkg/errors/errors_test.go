// Copyright 2026 Google LLC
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

package errors_test

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	v1beta1helper "github.com/gardener/gardener/pkg/api/core/v1beta1/helper"
	gardencorev1beta1 "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	"github.com/gardener/gardener/pkg/controllerutils/reconciler"

	providererrors "github.com/gardener/gardener-extension-provider-gdc/pkg/errors"
)

const (
	nodeSubnetError   = `error creating infrastructure node subnet "example-shoot" (project: example-project, nodeCIDR: 10.0.0.0/24): unable to get Subnet: subnets.ipam.global.gdc.goog "example-shoot" is forbidden: User "system:serviceaccount:example-project:example-infrastructure-admin" cannot get resource "subnets" in API group "ipam.global.gdc.goog" in the namespace "example-project"`
	egressSubnetError = `failed to create egress subnet in zone example-zone-a: subnets.ipam.gdc.goog "shoot--example-project--example-shoot-example-zone-a" is forbidden: User "system:serviceaccount:example-project:example-infrastructure-admin" cannot get resource "subnets" in API group "ipam.gdc.goog" in the namespace "example-project"`
	seedStatusError   = `patch status for infrastructure "example-shoot": infrastructures.extensions.gardener.cloud "example-shoot" is forbidden: User "system:serviceaccount:extension-provider-gdc:gardener-extension-provider-gdc" cannot patch resource "infrastructures/status" in API group "extensions.gardener.cloud" in the namespace "shoot--example-project--example-shoot"`
)

func TestDetermineErrorSubnetPermissions(t *testing.T) {
	tests := []struct {
		name      string
		message   string
		wantCodes []gardencorev1beta1.ErrorCode
	}{
		{
			name:      "global node subnet get forbidden",
			message:   nodeSubnetError,
			wantCodes: []gardencorev1beta1.ErrorCode{gardencorev1beta1.ErrorInfraUnauthorized},
		},
		{
			name:      "zonal egress subnet get forbidden",
			message:   egressSubnetError,
			wantCodes: []gardencorev1beta1.ErrorCode{gardencorev1beta1.ErrorInfraUnauthorized},
		},
		{
			name:      "combined subnet permission failures",
			message:   nodeSubnetError + ", " + egressSubnetError,
			wantCodes: []gardencorev1beta1.ErrorCode{gardencorev1beta1.ErrorInfraUnauthorized},
		},
		{
			name:      "subnet create forbidden",
			message:   `subnets.ipam.gdc.goog "test" is forbidden: User "test" cannot create resource "subnets" in API group "ipam.gdc.goog" in the namespace "example-project"`,
			wantCodes: []gardencorev1beta1.ErrorCode{gardencorev1beta1.ErrorInfraUnauthorized},
		},
		{
			// A list or watch of a collection has no object name in front of "is forbidden".
			name:      "collection list forbidden",
			message:   `subnets.ipam.gdc.goog is forbidden: User "system:serviceaccount:example-project:example-infrastructure-admin" cannot list resource "subnets" in API group "ipam.gdc.goog" in the namespace "example-project"`,
			wantCodes: []gardencorev1beta1.ErrorCode{gardencorev1beta1.ErrorInfraUnauthorized},
		},
		{
			name:      "cluster-scoped list forbidden",
			message:   `projects.resourcemanager.gdc.goog is forbidden: User "system:serviceaccount:example-project:example-infrastructure-admin" cannot list resource "projects" in API group "resourcemanager.gdc.goog" at the cluster scope`,
			wantCodes: []gardencorev1beta1.ErrorCode{gardencorev1beta1.ErrorInfraUnauthorized},
		},
		{
			name:      "subresource update forbidden",
			message:   `virtualmachines.virtualmachine.gdc.goog "bastion" is forbidden: User "system:serviceaccount:example-project:example-infrastructure-admin" cannot update resource "virtualmachines/status" in API group "virtualmachine.gdc.goog" in the namespace "example-project"`,
			wantCodes: []gardencorev1beta1.ErrorCode{gardencorev1beta1.ErrorInfraUnauthorized},
		},
		{
			name:      "existing access denied classification",
			message:   "AccessDenied",
			wantCodes: []gardencorev1beta1.ErrorCode{gardencorev1beta1.ErrorInfraUnauthorized},
		},
		{
			name:    "forbidden field validation",
			message: "spec.networks: Forbidden: field is immutable",
		},
		{
			name:    "forbidden admission policy",
			message: `subnets.ipam.gdc.goog "test" is forbidden: violates admission policy`,
		},
		{
			// taskrunner joins the errors of parallel tasks with ", ": the RBAC pattern must not
			// match across the "is forbidden: User" of one error and the "cannot ... resource" of another.
			name:    "two joined non-RBAC errors are not bridged",
			message: `subnets.ipam.gdc.goog "a" is forbidden: User "example-user" has a pending approval, virtualmachines.virtualmachine.gdc.goog "b": cannot update resource "b" while it is locked`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := providererrors.DetermineError(errors.New(tt.message))
			if got := v1beta1helper.ExtractErrorCodes(err); !slices.Equal(got, tt.wantCodes) {
				t.Fatalf("DetermineError() codes = %v, want %v", got, tt.wantCodes)
			}
			if err.Error() != tt.message {
				t.Fatalf("DetermineError() message = %q, want %q", err.Error(), tt.message)
			}
		})
	}
}

func TestDetermineErrorPreservesRequeueAfter(t *testing.T) {
	const requeueAfter = 30 * time.Second
	forbidden := errors.New(egressSubnetError)

	tests := []struct {
		name string
		err  error
	}{
		{
			name: "direct RequeueAfterError",
			err:  &reconciler.RequeueAfterError{Cause: forbidden, RequeueAfter: requeueAfter},
		},
		{
			name: "wrapped RequeueAfterError",
			err:  fmt.Errorf("reconcile failed: %w", &reconciler.RequeueAfterError{Cause: forbidden, RequeueAfter: requeueAfter}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := providererrors.DetermineError(tt.err).(*reconciler.RequeueAfterError)
			if !ok {
				t.Fatalf("DetermineError() returned %T, want *reconciler.RequeueAfterError", providererrors.DetermineError(tt.err))
			}
			if got.RequeueAfter != requeueAfter {
				t.Errorf("RequeueAfter = %s, want %s", got.RequeueAfter, requeueAfter)
			}
			want := []gardencorev1beta1.ErrorCode{gardencorev1beta1.ErrorInfraUnauthorized}
			if codes := v1beta1helper.ExtractErrorCodes(got.Cause); !slices.Equal(codes, want) {
				t.Errorf("cause codes = %v, want %v", codes, want)
			}
		})
	}
}

func TestDetermineErrorUnclassified(t *testing.T) {
	if providererrors.Unclassified(nil) != nil {
		t.Fatal("Unclassified(nil) must be nil")
	}

	seedErr := errors.New(seedStatusError)

	// The same message is classified when it is not marked: this guards the test against a
	// regex change that would make the cases below pass for the wrong reason.
	if codes := v1beta1helper.ExtractErrorCodes(providererrors.DetermineError(seedErr)); len(codes) == 0 {
		t.Fatalf("test setup: expected the unmarked Seed error to be classified, got no codes")
	}

	tests := []struct {
		name string
		err  error
	}{
		{
			name: "marked directly",
			err:  providererrors.Unclassified(seedErr),
		},
		{
			name: "marked and wrapped",
			err:  fmt.Errorf("failed to update BackupBucket annotations: %w", providererrors.Unclassified(seedErr)),
		},
		{
			name: "marked with RetryableError prefix",
			err:  fmt.Errorf("RetryableError: failed to update BackupBucket annotations: %w", providererrors.Unclassified(seedErr)),
		},
		{
			name: "marked cause of a RequeueAfterError",
			err:  &reconciler.RequeueAfterError{Cause: providererrors.Unclassified(seedErr), RequeueAfter: time.Minute},
		},
		{
			name: "marked cause of a wrapped RequeueAfterError",
			err:  fmt.Errorf("reconcile failed: %w", &reconciler.RequeueAfterError{Cause: providererrors.Unclassified(seedErr), RequeueAfter: time.Minute}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := providererrors.DetermineError(tt.err)
			if got != tt.err {
				t.Errorf("DetermineError() returned a new error %T (%v), want the input unchanged", got, got)
			}
			if codes := v1beta1helper.ExtractErrorCodes(got); len(codes) != 0 {
				t.Errorf("codes = %v, want none", codes)
			}
			// *reconciler.RequeueAfterError does not implement Unwrap, so errors.Is cannot see its cause.
			var requeueAfter *reconciler.RequeueAfterError
			if errors.As(got, &requeueAfter) {
				got = requeueAfter.Cause
			}
			if !errors.Is(got, seedErr) {
				t.Errorf("errors.Is(got, seedErr) = false, want true")
			}
		})
	}
}
