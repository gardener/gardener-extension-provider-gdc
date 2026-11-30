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

package validator

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"

	"github.com/gardener/gardener/extensions/pkg/webhook"
	"github.com/gardener/gardener/pkg/api/core/helper"
	"github.com/gardener/gardener/pkg/apis/core"
	gardencorev1beta1 "github.com/gardener/gardener/pkg/apis/core/v1beta1"
	v1beta1constants "github.com/gardener/gardener/pkg/apis/core/v1beta1/constants"
	"github.com/gardener/gardener/pkg/utils/gardener"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/gardener/gardener-extension-provider-gdc/pkg/apis/gdc"
	"github.com/gardener/gardener-extension-provider-gdc/pkg/apis/gdc/validation"
	gdcext "github.com/gardener/gardener-extension-provider-gdc/pkg/gdc"
)

var (
	specPath                 = field.NewPath("spec")
	networkPath              = specPath.Child("networking")
	providerPath             = specPath.Child("provider")
	infrastructureConfigPath = providerPath.Child("infrastructureConfig")
	workersPath              = providerPath.Child("workers")
)

// shoot implements the webhookextension.Validator
// https://github.com/gardener/gardener/extensions/pkg/webhook/validator.go
type shoot struct {
	client         client.Client
	decoder        runtime.Decoder
	lenientDecoder runtime.Decoder
}

// NewShootValidator returns a new instance of a shoot validator.
func NewShootValidator(mgr manager.Manager) webhook.Validator {
	return &shoot{
		client:         mgr.GetClient(),
		decoder:        serializer.NewCodecFactory(mgr.GetScheme(), serializer.EnableStrict).UniversalDecoder(),
		lenientDecoder: serializer.NewCodecFactory(mgr.GetScheme()).UniversalDecoder(),
	}
}

// Validate validates the given shoot objects.
func (s *shoot) Validate(ctx context.Context, newObj, oldObj client.Object) error {
	shoot, ok := newObj.(*core.Shoot)
	if !ok {
		return fmt.Errorf("wrong object type %T", newObj)
	}

	// Skip if it's a workerless Shoot
	if helper.IsWorkerless(shoot) {
		return nil
	}

	if oldObj != nil {
		oldShoot, ok := oldObj.(*core.Shoot)
		if !ok {
			return fmt.Errorf("wrong object type %T for old object", oldObj)
		}
		return s.validateUpdate(ctx, oldShoot, shoot)
	}

	return s.validateCreate(ctx, shoot)
}

// getAllowedZonesFromCloudProfile fetches the set of allowed regions from the Cloud Profile.
func getAllowedZonesFromCloudProfile(cloudProfile *gardencorev1beta1.CloudProfile) map[string]bool {
	allowedZones := map[string]bool{}
	for _, region := range cloudProfile.Spec.Regions {
		for _, zone := range region.Zones {
			allowedZones[zone.Name] = true
		}
	}

	return allowedZones
}

func (s *shoot) validateContext(ctx context.Context, valContext *validationContext, checkNodeCIDROverlap bool) field.ErrorList {
	allErrors := field.ErrorList{}
	cloudprofileZones := getAllowedZonesFromCloudProfile(valContext.cloudProfile)
	if valContext.shoot.Spec.Networking != nil {
		allErrors = append(allErrors, validation.ValidateNetworking(valContext.shoot.Spec.Networking, networkPath)...)
		allErrors = append(allErrors, validation.ValidateInfrastructureConfig(valContext.infrastructureConfig, cloudprofileZones, valContext.shoot.Spec.Networking.Nodes, infrastructureConfigPath)...)
		if checkNodeCIDROverlap {
			if err := s.validateNodeCIDRNotOverlap(ctx, valContext.infrastructureConfig, valContext.shoot); err != nil {
				allErrors = append(allErrors, err)
			}
		}
	}
	allErrors = append(allErrors, validation.ValidateWorkers(valContext.shoot.Spec.Provider.Workers, cloudprofileZones, valContext.infrastructureConfig, workersPath)...)

	for i, worker := range valContext.shoot.Spec.Provider.Workers {
		if worker.ProviderConfig != nil {
			workerConfig, err := DecodeWorkerConfig(s.decoder, worker.ProviderConfig)
			if err != nil {
				allErrors = append(allErrors, field.Invalid(workersPath.Index(i).Child("providerConfig"), worker.ProviderConfig, fmt.Sprintf("unable to decode worker providerConfig: %v", err)))
			} else if workerConfig != nil {
				allErrors = append(allErrors, validation.ValidateWorkerConfig(workerConfig, workersPath.Index(i).Child("providerConfig"))...)
			}
		}
	}

	return allErrors
}

func (s *shoot) validateCreate(ctx context.Context, shoot *core.Shoot) error {
	validationContext, err := newValidationContext(ctx, s.decoder, s.client, shoot)
	if err != nil {
		return err
	}

	return s.validateContext(ctx, validationContext, true).ToAggregate()
}

func (s *shoot) validateUpdate(ctx context.Context, oldShoot, currentShoot *core.Shoot) error {
	oldValContext, err := newValidationContext(ctx, s.lenientDecoder, s.client, oldShoot)
	if err != nil {
		return err
	}

	currentValContext, err := newValidationContext(ctx, s.decoder, s.client, currentShoot)
	if err != nil {
		return err
	}

	// A shoot that was admitted before is only checked for node CIDR overlaps again when the values
	// the check compares change, and never while it is being deleted.
	checkNodeCIDROverlap := currentShoot.DeletionTimestamp == nil &&
		(oldValContext.infrastructureConfig.Networks.NodeCIDR != currentValContext.infrastructureConfig.Networks.NodeCIDR ||
			!reflect.DeepEqual(buildCoreCloudProfileReference(oldShoot), buildCoreCloudProfileReference(currentShoot)))

	if errList := s.validateContext(ctx, currentValContext, checkNodeCIDROverlap); len(errList) > 0 {
		return errList.ToAggregate()
	}

	allErrors := field.ErrorList{}

	var (
		oldInfrastructureConfig, currentInfrastructureConfig = oldValContext.infrastructureConfig, currentValContext.infrastructureConfig
	)

	if !reflect.DeepEqual(oldInfrastructureConfig, currentInfrastructureConfig) {
		allErrors = append(allErrors, validation.ValidateInfrastructureConfigUpdate(oldInfrastructureConfig, currentInfrastructureConfig, infrastructureConfigPath)...)
	}

	// no rules enforced for worker update

	return allErrors.ToAggregate()
}

func (s *shoot) validateNodeCIDRNotOverlap(ctx context.Context, infrastructureConfig *gdc.InfrastructureConfig, shoot *core.Shoot) *field.Error {
	_, currentNodeCIDR, err := net.ParseCIDR(infrastructureConfig.Networks.NodeCIDR)
	if err != nil {
		return field.Invalid(infrastructureConfigPath.Child("nodecidr"), infrastructureConfig.Networks.NodeCIDR, fmt.Sprintf("error parsing infraConfig NodeCIDR: %v", err.Error()))
	}

	ncpCache := make(map[client.ObjectKey]string)
	currentRootProfile, err := s.resolveRootCloudProfileName(ctx, shoot.Namespace, buildCoreCloudProfileReference(shoot), ncpCache)
	if err != nil {
		return field.InternalError(infrastructureConfigPath.Child("nodecidr"), fmt.Errorf("error resolving root cloud profile for shoot: %w", err))
	}

	shootList := &gardencorev1beta1.ShootList{}
	if err := s.client.List(ctx, shootList); err != nil {
		return field.InternalError(infrastructureConfigPath.Child("nodecidr"), fmt.Errorf("error listing shoot CRs: %v", err))
	}

	for i := range shootList.Items {
		otherShoot := &shootList.Items[i]
		if shoot.Namespace == otherShoot.Namespace && shoot.Name == otherShoot.Name {
			continue
		}
		if otherShoot.Spec.Provider.Type != "" && otherShoot.Spec.Provider.Type != gdcext.Type {
			continue
		}
		if otherShoot.Spec.Provider.InfrastructureConfig == nil {
			continue
		}

		// Resolve both shoots to their root CloudProfile so shoots referencing
		// NamespacedCloudProfiles are compared against all shoots in the same organization.
		otherRootProfile, err := s.resolveRootCloudProfileName(ctx, otherShoot.Namespace, gardener.BuildV1beta1CloudProfileReference(otherShoot), ncpCache)
		if apierrors.IsNotFound(err) {
			// A shoot whose NamespacedCloudProfile is gone cannot be compared and must not block other shoots.
			continue
		}
		if errors.Is(err, errCloudProfileNotResolvable) {
			// The same holds for a shoot whose cloud profile reference is malformed.
			logger.Info("Skipping existing shoot with an unresolvable cloud profile reference during NodeCIDR overlap validation",
				"otherShoot", client.ObjectKey{Namespace: otherShoot.Namespace, Name: otherShoot.Name}.String(), "reason", err.Error())
			continue
		}
		if err != nil {
			logger.Error(err, "Failed to resolve root CloudProfile of existing shoot during NodeCIDR overlap validation",
				"shoot", client.ObjectKey{Namespace: shoot.Namespace, Name: shoot.Name}.String(),
				"otherShoot", client.ObjectKey{Namespace: otherShoot.Namespace, Name: otherShoot.Name}.String())
			if otherShoot.Namespace == shoot.Namespace {
				return field.InternalError(infrastructureConfigPath.Child("nodecidr"),
					fmt.Errorf("error resolving cloud profile of existing shoot %q: %w", otherShoot.Name, err))
			}
			return field.InternalError(infrastructureConfigPath.Child("nodecidr"),
				fmt.Errorf("error resolving cloud profile of an existing shoot"))
		}
		if currentRootProfile != otherRootProfile {
			continue
		}

		// An existing shoot whose node CIDR cannot be read is skipped: it cannot be
		// compared, and it must not block every other shoot of the same cloud profile.
		otherInfraConfig, err := DecodeInfrastructureConfig(s.lenientDecoder, otherShoot.Spec.Provider.InfrastructureConfig)
		if err != nil {
			logger.Error(err, "Skipping existing shoot with an undecodable InfrastructureConfig during NodeCIDR overlap validation",
				"otherShoot", client.ObjectKey{Namespace: otherShoot.Namespace, Name: otherShoot.Name}.String())
			continue
		}

		_, otherCIDR, err := net.ParseCIDR(otherInfraConfig.Networks.NodeCIDR)
		if err != nil || otherCIDR == nil {
			logger.Error(err, "Skipping existing shoot with an unparseable NodeCIDR during NodeCIDR overlap validation",
				"otherShoot", client.ObjectKey{Namespace: otherShoot.Namespace, Name: otherShoot.Name}.String(),
				"otherNodeCIDR", otherInfraConfig.Networks.NodeCIDR)
			continue
		}

		if cidrOverlap(otherCIDR, currentNodeCIDR) {
			// Shoots in other namespaces belong to other projects: do not disclose their names or
			// node ranges to the requester. The details are logged for operators instead.
			detail := fmt.Sprintf("NodeCIDR \"%s\" overlaps with the nodeCIDR of another shoot using the same cloud profile", currentNodeCIDR.String())
			if otherShoot.Namespace == shoot.Namespace {
				detail = fmt.Sprintf("NodeCIDR \"%s\" overlaps with the nodeCIDR \"%s\" of shoot with name \"%q\"", currentNodeCIDR.String(), otherCIDR.String(), otherShoot.Name)
			} else {
				logger.Info("Rejecting shoot because its NodeCIDR overlaps with a shoot in another namespace",
					"shoot", client.ObjectKey{Namespace: shoot.Namespace, Name: shoot.Name}.String(), "nodeCIDR", currentNodeCIDR.String(),
					"otherShoot", client.ObjectKey{Namespace: otherShoot.Namespace, Name: otherShoot.Name}.String(), "otherNodeCIDR", otherCIDR.String())
			}
			return field.Invalid(infrastructureConfigPath.Child("nodecidr"), currentNodeCIDR.String(), detail)
		}
	}

	return nil
}

func buildCoreCloudProfileReference(shoot *core.Shoot) *gardencorev1beta1.CloudProfileReference {
	if shoot == nil {
		return nil
	}
	if shoot.Spec.CloudProfile != nil {
		kind := shoot.Spec.CloudProfile.Kind
		if kind == "" {
			kind = v1beta1constants.CloudProfileReferenceKindCloudProfile
		}
		return &gardencorev1beta1.CloudProfileReference{
			Kind: kind,
			Name: shoot.Spec.CloudProfile.Name,
		}
	}
	//nolint:staticcheck // SA1019: CloudProfileName remains supported as a fallback when CloudProfile is unset.
	if shoot.Spec.CloudProfileName != nil && *shoot.Spec.CloudProfileName != "" {
		return &gardencorev1beta1.CloudProfileReference{
			Kind: v1beta1constants.CloudProfileReferenceKindCloudProfile,
			Name: *shoot.Spec.CloudProfileName, //nolint:staticcheck // SA1019: CloudProfileName remains supported as a fallback when CloudProfile is unset.
		}
	}
	return nil
}

// errCloudProfileNotResolvable marks a cloud profile reference that cannot be resolved to a root
// CloudProfile because of what it contains, as opposed to an error reading it.
var errCloudProfileNotResolvable = errors.New("cloud profile reference is not resolvable")

func (s *shoot) resolveRootCloudProfileName(
	ctx context.Context,
	namespace string,
	ref *gardencorev1beta1.CloudProfileReference,
	ncpCache map[client.ObjectKey]string,
) (string, error) {
	if ref == nil || ref.Name == "" {
		return "", fmt.Errorf("%w: it is not set", errCloudProfileNotResolvable)
	}

	switch ref.Kind {
	case "", v1beta1constants.CloudProfileReferenceKindCloudProfile:
		return ref.Name, nil
	case v1beta1constants.CloudProfileReferenceKindNamespacedCloudProfile:
		key := client.ObjectKey{Namespace: namespace, Name: ref.Name}
		if parentName, ok := ncpCache[key]; ok {
			return parentName, nil
		}
		ncp := &gardencorev1beta1.NamespacedCloudProfile{}
		if err := s.client.Get(ctx, key, ncp); err != nil {
			return "", fmt.Errorf("failed to get NamespacedCloudProfile %q: %w", key.String(), err)
		}
		if ncp.Spec.Parent.Kind != "" && ncp.Spec.Parent.Kind != v1beta1constants.CloudProfileReferenceKindCloudProfile {
			return "", fmt.Errorf("%w: unsupported parent kind %q for NamespacedCloudProfile %q", errCloudProfileNotResolvable, ncp.Spec.Parent.Kind, key.String())
		}
		if ncp.Spec.Parent.Name == "" {
			return "", fmt.Errorf("%w: NamespacedCloudProfile %q has an empty parent CloudProfile name", errCloudProfileNotResolvable, key.String())
		}
		ncpCache[key] = ncp.Spec.Parent.Name
		return ncp.Spec.Parent.Name, nil
	default:
		return "", fmt.Errorf("%w: unsupported cloud profile reference kind %q", errCloudProfileNotResolvable, ref.Kind)
	}
}

type validationContext struct {
	shoot                *core.Shoot
	infrastructureConfig *gdc.InfrastructureConfig
	cloudProfileConfig   *gdc.CloudProfileConfig
	cloudProfile         *gardencorev1beta1.CloudProfile
}

func newValidationContext(ctx context.Context, decoder runtime.Decoder, c client.Client, shoot *core.Shoot) (*validationContext, error) {
	if shoot.Spec.Provider.InfrastructureConfig == nil {
		return nil, field.Required(infrastructureConfigPath, "infrastructureConfig must be set for GDCH shoots")
	}
	infrastructureConfig, err := DecodeInfrastructureConfig(decoder, shoot.Spec.Provider.InfrastructureConfig)
	if err != nil {
		return nil, fmt.Errorf("error decoding infrastructureConfig: %v", err)
	}

	shootV1Beta1 := &gardencorev1beta1.Shoot{}
	if err := gardencorev1beta1.Convert_core_Shoot_To_v1beta1_Shoot(shoot, shootV1Beta1, nil); err != nil {
		return nil, err
	}

	cloudProfile, err := gardener.GetCloudProfile(ctx, c, shootV1Beta1)
	if err != nil {
		return nil, err
	}
	if cloudProfile == nil {
		return nil, fmt.Errorf("cloudprofile could not be found")
	}

	if cloudProfile.Spec.ProviderConfig == nil {
		return nil, fmt.Errorf("providerConfig is not given for cloud profile %q", cloudProfile.Name)
	}

	cloudProfileConfig, err := DecodeCloudProfileConfig(decoder, cloudProfile.Spec.ProviderConfig)
	if err != nil {
		return nil, fmt.Errorf("an error occurred while reading the cloud profile %q: %v", cloudProfile.Name, err)
	}

	return &validationContext{
		shoot:                shoot,
		infrastructureConfig: infrastructureConfig,
		cloudProfile:         cloudProfile,
		cloudProfileConfig:   cloudProfileConfig,
	}, nil
}

func cidrOverlap(cidr1, cidr2 *net.IPNet) bool {
	return cidr1 != nil && cidr2 != nil && (cidr1.Contains(cidr2.IP) || cidr2.Contains(cidr1.IP))
}
