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
	"slices"
	"testing"

	v1beta1helper "github.com/gardener/gardener/pkg/api/core/v1beta1/helper"
	gardencorev1beta1 "github.com/gardener/gardener/pkg/apis/core/v1beta1"

	providererrors "github.com/gardener/gardener-extension-provider-gdc/pkg/errors"
)

func TestDetermineErrorSubnetPermissions(t *testing.T) {
	const (
		nodeSubnetError   = `error creating infrastructure node subnet "example-shoot" (project: example-project, nodeCIDR: 10.0.0.0/24): unable to get Subnet: subnets.ipam.global.gdc.goog "example-shoot" is forbidden: User "system:serviceaccount:example-project:example-infrastructure-admin" cannot get resource "subnets" in API group "ipam.global.gdc.goog" in the namespace "example-project"`
		egressSubnetError = `failed to create egress subnet in zone example-zone-a: subnets.ipam.gdc.goog "shoot--example-project--example-shoot-example-zone-a" is forbidden: User "system:serviceaccount:example-project:example-infrastructure-admin" cannot get resource "subnets" in API group "ipam.gdc.goog" in the namespace "example-project"`
	)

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
