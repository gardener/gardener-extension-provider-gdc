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

package infrastructure

import (
	"context"
	"fmt"
	"slices"

	extensionscontroller "github.com/gardener/gardener/extensions/pkg/controller"
	"github.com/gardener/gardener/extensions/pkg/controller/infrastructure"
	extensionsv1alpha1 "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	gdcconstants "github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/constants"
	gdcapis "github.com/gardener/gardener-extension-provider-gdc/pkg/apis/gdc"
	"github.com/gardener/gardener-extension-provider-gdc/pkg/cloudprofile"
	"github.com/gardener/gardener-extension-provider-gdc/pkg/gdc"
)

// configValidator implements ConfigValidator for GDCH infrastructure resources.
// https://github.com/gardener/gardener/blob/master/extensions/pkg/controller/infrastructure/configvalidator.go
type configValidator struct {
	client  client.Client
	decoder runtime.Decoder
	logger  logr.Logger
}

// NewConfigValidator creates a new ConfigValidator.
func NewConfigValidator(mgr manager.Manager, logger logr.Logger) infrastructure.ConfigValidator {
	return &configValidator{
		client:  mgr.GetClient(),
		decoder: serializer.NewCodecFactory(mgr.GetScheme(), serializer.EnableStrict).UniversalDecoder(),
		logger:  logger.WithName("gdch-infrastructure-config-validator"),
	}
}

// Validate validates the provider config of the given infrastructure resource against
// the shoot's cloud provider credentials and CloudProfile configuration.
func (c *configValidator) Validate(ctx context.Context, infra *extensionsv1alpha1.Infrastructure) field.ErrorList {
	allErrs := field.ErrorList{}
	providerConfigPath := field.NewPath("spec", "providerConfig")
	secretRefPath := field.NewPath("spec", "secretRef")

	if infra == nil {
		return append(allErrs, field.InternalError(field.NewPath(""), fmt.Errorf("infrastructure resource is nil")))
	}

	if infra.Spec.ProviderConfig == nil || len(infra.Spec.ProviderConfig.Raw) == 0 {
		return append(allErrs, field.Required(providerConfigPath, "provider config must be specified"))
	}

	infraConfig, err := decodeInfrastructureConfig(c.decoder, infra)
	if err != nil {
		return append(allErrs, field.Invalid(providerConfigPath, "(invalid)", err.Error()))
	}

	cluster, err := extensionscontroller.GetCluster(ctx, c.client, infra.Namespace)
	if err != nil {
		return append(allErrs, field.InternalError(providerConfigPath, fmt.Errorf("could not get cluster for namespace %q: %w", infra.Namespace, err)))
	}

	cp, err := cloudprofile.GetFromCluster(cluster, c.decoder)
	if err != nil {
		return append(allErrs, field.InternalError(providerConfigPath, fmt.Errorf("could not get cloud profile: %w", err)))
	}
	if cp.OrgConfig == nil {
		return append(allErrs, field.InternalError(providerConfigPath, fmt.Errorf("cloud profile orgConfig is not set")))
	}

	secretRefValue := fmt.Sprintf("%s/%s", infra.Spec.SecretRef.Namespace, infra.Spec.SecretRef.Name)
	secret, err := extensionscontroller.GetSecretByReference(ctx, c.client, &infra.Spec.SecretRef)
	if err != nil {
		// Not being able to read the secret is not a configuration problem, so it is retried.
		return append(allErrs, field.InternalError(secretRefPath, fmt.Errorf("could not get secret %q: %w", secretRefValue, err)))
	}
	serviceAccount, err := gdc.GetServiceAccountFromJSON(secret.Data[gdcconstants.ServiceAccountJSONField])
	if err != nil {
		return append(allErrs, field.Invalid(secretRefPath, secretRefValue, fmt.Sprintf("invalid service account in secret key %q: %v", gdcconstants.ServiceAccountJSONField, err)))
	}

	allErrs = append(allErrs, validateParentSubnetProjects(infraConfig, serviceAccount.Project, cp.OrgConfig, providerConfigPath)...)
	allErrs = append(allErrs, validateConfiguredZones(infraConfig, cp.OrgConfig, providerConfigPath)...)

	if serviceAccount.TokenURI != "" {
		if err := gdc.ValidateTokenURIForCloudProfile(serviceAccount.TokenURI, cp.OrgConfig); err != nil {
			allErrs = append(allErrs, field.Invalid(secretRefPath, secretRefValue, err.Error()))
		}
	}

	if len(allErrs) > 0 {
		c.logger.Info("Infrastructure configuration validation failed",
			"infrastructure", client.ObjectKeyFromObject(infra).String(),
			"errorCount", len(allErrs))
	}

	return allErrs
}

func decodeInfrastructureConfig(decoder runtime.Decoder, infra *extensionsv1alpha1.Infrastructure) (*gdcapis.InfrastructureConfig, error) {
	pc := infra.Spec.ProviderConfig
	if pc == nil || len(pc.Raw) == 0 {
		return nil, fmt.Errorf("provider config is not specified")
	}

	config := &gdcapis.InfrastructureConfig{}
	if _, _, err := decoder.Decode(pc.Raw, nil, config); err != nil {
		return nil, fmt.Errorf("decode infrastructure config: %w", err)
	}
	return config, nil
}

// validateParentSubnetProjects restricts the parent subnet project (ParentReference.Namespace or the
// legacy ParentSubnetProject) to the shoot's own GDC project and the projects listed in CloudProfile
// orgConfig.allowedParentSubnetProjects. Nothing is restricted while that list is empty.
func validateParentSubnetProjects(
	infraConfig *gdcapis.InfrastructureConfig,
	serviceAccountProject string,
	orgConfig *gdcapis.OrgConfig,
	fldPath *field.Path,
) field.ErrorList {
	allErrs := field.ErrorList{}
	if orgConfig == nil || len(orgConfig.AllowedParentSubnetProjects) == 0 {
		return allErrs
	}
	networksPath := fldPath.Child("networks")

	isAllowed := func(project string) bool {
		return project == "" || project == serviceAccountProject || slices.Contains(orgConfig.AllowedParentSubnetProjects, project)
	}

	if infraConfig.Networks.ParentReference != nil && infraConfig.Networks.ParentReference.Namespace != nil {
		parentNS := *infraConfig.Networks.ParentReference.Namespace
		if !isAllowed(parentNS) {
			allErrs = append(allErrs, field.Forbidden(
				networksPath.Child("parentReference", "namespace"),
				fmt.Sprintf("parent subnet project %q is not allowed for shoot project %q; must match the shoot's GDC project or be listed in CloudProfile orgConfig.allowedParentSubnetProjects", parentNS, serviceAccountProject),
			))
		}
	}

	if infraConfig.Networks.ParentSubnetProject != "" {
		if !isAllowed(infraConfig.Networks.ParentSubnetProject) {
			allErrs = append(allErrs, field.Forbidden(
				networksPath.Child("parentSubnetProject"),
				fmt.Sprintf("parent subnet project %q is not allowed for shoot project %q; must match the shoot's GDC project or be listed in CloudProfile orgConfig.allowedParentSubnetProjects", infraConfig.Networks.ParentSubnetProject, serviceAccountProject),
			))
		}
	}

	return allErrs
}

func validateConfiguredZones(
	infraConfig *gdcapis.InfrastructureConfig,
	orgConfig *gdcapis.OrgConfig,
	fldPath *field.Path,
) field.ErrorList {
	allErrs := field.ErrorList{}
	zonesPath := fldPath.Child("networks", "zones")

	if len(infraConfig.Networks.Zones) == 0 {
		return append(allErrs, field.Required(zonesPath, "must specify at least one zone"))
	}

	allowedZones := sets.New[string]()
	if orgConfig != nil {
		for _, z := range orgConfig.Zones {
			if z != nil && z.Name != "" {
				allowedZones.Insert(z.Name)
			}
		}
	}
	validZones := sets.List(allowedZones)

	for i, z := range infraConfig.Networks.Zones {
		zoneNamePath := zonesPath.Index(i).Child("name")
		if z.Name == "" {
			allErrs = append(allErrs, field.Required(zoneNamePath, "must specify the zone name"))
		} else if !allowedZones.Has(z.Name) {
			allErrs = append(allErrs, field.NotSupported(zoneNamePath, z.Name, validZones))
		}
	}

	return allErrs
}
