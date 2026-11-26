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

package validation

import (
	"bytes"
	"encoding/pem"
	"fmt"
	"slices"
	"strings"
	"unicode"

	"github.com/gardener/gardener/pkg/api/core/helper"
	"github.com/gardener/gardener/pkg/apis/core"
	v1beta1constants "github.com/gardener/gardener/pkg/apis/core/v1beta1/constants"
	"k8s.io/apimachinery/pkg/util/validation/field"

	apisgdc "github.com/gardener/gardener-extension-provider-gdc/pkg/apis/gdc"
)

// ValidateCloudProfileConfig validates a CloudProfileConfig object.
func ValidateCloudProfileConfig(cpConfig *apisgdc.CloudProfileConfig, machineImages []core.MachineImage, fldPath *field.Path, allowedRegions map[string]bool) field.ErrorList {
	allErrs := field.ErrorList{}
	machineImagesPath := fldPath.Child("machineImages")
	orgConfigPath := fldPath.Child("orgConfig")

	allErrs = append(allErrs, validateMachineImages(cpConfig, machineImages, machineImagesPath)...)
	allErrs = append(allErrs, ValidateOrgConfig(cpConfig, orgConfigPath, allowedRegions)...)

	return allErrs
}

func validateVersions(versionsConfig []apisgdc.MachineImageVersion, versions []core.ExpirableVersion, fldPath *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}

	for _, version := range versions {
		var processed bool
		for j, versionConfig := range versionsConfig {
			jdxPath := fldPath.Index(j)
			if version.Version == versionConfig.Version {
				if len(versionConfig.Image) == 0 {
					allErrs = append(allErrs, field.Required(jdxPath.Child("image"), "must provide an image"))
				} else {
					allErrs = append(allErrs, validateSafeScalar(versionConfig.Image, jdxPath.Child("image"))...)
				}
				for k, flavor := range versionConfig.CapabilityFlavors {
					if flavor.Image != "" {
						allErrs = append(allErrs, validateSafeScalar(flavor.Image, jdxPath.Child("capabilityFlavors").Index(k).Child("image"))...)
					}
				}
				if !slices.Contains(v1beta1constants.ValidArchitectures, *versionConfig.Architecture) {
					allErrs = append(allErrs, field.NotSupported(jdxPath.Child("architecture"), *versionConfig.Architecture, v1beta1constants.ValidArchitectures))
				}
				processed = true
				break
			}
		}
		if !processed {
			allErrs = append(allErrs, field.Required(fldPath, fmt.Sprintf("must provide an image mapping for version %q", version.Version)))
		}
	}

	return allErrs
}

func validateMachineImages(cpConfig *apisgdc.CloudProfileConfig, machineImages []core.MachineImage, machineImagesPath *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}

	for _, image := range machineImages {
		var processed bool
		for i, imageConfig := range cpConfig.MachineImages {
			if image.Name == imageConfig.Name {
				if imageConfig.Project != "" {
					allErrs = append(allErrs, validateSafeScalar(imageConfig.Project, machineImagesPath.Index(i).Child("project"))...)
				}
				allErrs = append(allErrs, validateVersions(imageConfig.Versions, helper.ToExpirableVersions(image.Versions), machineImagesPath.Index(i).Child("versions"))...)
				processed = true
				break
			}
		}
		if !processed && len(image.Versions) > 0 {
			allErrs = append(allErrs, field.Required(machineImagesPath, fmt.Sprintf("must provide an image mapping for image %q", image.Name)))
		}
	}
	return allErrs
}

func ValidateOrgConfig(cpConfig *apisgdc.CloudProfileConfig, orgFieldsPath *field.Path, allowedRegions map[string]bool) field.ErrorList {
	allErrs := field.ErrorList{}

	if cpConfig.OrgConfig == nil {
		allErrs = append(allErrs, field.Required(orgFieldsPath, "must provide an orgConfig"))
		return allErrs
	}

	if cpConfig.OrgConfig.OrgName != "" {
		allErrs = append(allErrs, validateSafeScalar(cpConfig.OrgConfig.OrgName, orgFieldsPath.Child("orgName"))...)
	}
	if cpConfig.OrgConfig.GlobalManagementAPI != "" {
		allErrs = append(allErrs, validateSafeScalar(cpConfig.OrgConfig.GlobalManagementAPI, orgFieldsPath.Child("globalManagementAPI"))...)
	}

	zonesPath := orgFieldsPath.Child("zones")
	if len(cpConfig.OrgConfig.Zones) == 0 {
		allErrs = append(allErrs, field.Required(zonesPath, "At least one zone must be specified"))
	} else {
		for i, zone := range cpConfig.OrgConfig.Zones {
			zonePath := zonesPath.Index(i)
			allErrs = append(allErrs, validateZoneEndpoints(zone, allowedRegions, zonePath)...)
		}
	}

	allErrs = append(allErrs, validateRegistryConfig(cpConfig.OrgConfig, orgFieldsPath)...)

	return allErrs
}

// validateZoneEndpoints validates a single ZoneEndpoints entry.
func validateZoneEndpoints(zone *apisgdc.ZoneEndpoints, allowedRegions map[string]bool, zonePath *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}

	if zone.Name == "" {
		allErrs = append(allErrs, field.Required(zonePath.Child("name"), "name must be specified for this zone entry"))
		return allErrs
	}

	if !allowedRegions[zone.Name] {
		allErrs = append(allErrs, field.Invalid(
			zonePath.Child("name"),
			zone.Name,
			fmt.Sprintf("zone %v is not a supported zone, must be defined in the CloudProfile regions", zone.Name),
		))
	}
	if zone.ManagementAPI == "" {
		allErrs = append(allErrs, field.Required(
			zonePath.Child("managementAPI"),
			"managementAPI must be specified for this zone entry",
		))
	} else {
		allErrs = append(allErrs, validateSafeScalar(zone.ManagementAPI, zonePath.Child("managementAPI"))...)
	}
	if zone.InfrastructureAPI == "" {
		allErrs = append(allErrs, field.Required(
			zonePath.Child("infrastructureAPI"),
			"infrastructureAPI must be specified for this zone entry",
		))
	} else {
		allErrs = append(allErrs, validateSafeScalar(zone.InfrastructureAPI, zonePath.Child("infrastructureAPI"))...)
	}

	return allErrs
}

// validateRegistryConfig validates the CAData/RegistryURL dependency and prevents TOML/YAML/INI injection.
func validateRegistryConfig(orgConfig *apisgdc.OrgConfig, orgFieldsPath *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}
	if orgConfig.RegistryURL != "" {
		allErrs = append(allErrs, validateSafeScalar(orgConfig.RegistryURL, orgFieldsPath.Child("registryURL"))...)
		if orgConfig.CAData == "" {
			allErrs = append(allErrs, field.Required(orgFieldsPath.Child("caData"), "caData must be specified when registryURL is set"))
		}
	}
	if orgConfig.CAData != "" {
		allErrs = append(allErrs, validateSafeCAData(orgConfig.CAData, orgFieldsPath.Child("caData"))...)
	}
	return allErrs
}

func validateSafeScalar(value string, fldPath *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}
	if strings.ContainsAny(value, "\"'") {
		allErrs = append(allErrs, field.Invalid(fldPath, value, "must not contain quotes"))
	}
	if strings.ContainsFunc(value, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
		allErrs = append(allErrs, field.Invalid(fldPath, value, "must not contain whitespace or control characters"))
	}
	return allErrs
}

func validateSafeCAData(value string, fldPath *field.Path) field.ErrorList {
	allErrs := field.ErrorList{}
	if strings.ContainsAny(value, "\"'") {
		allErrs = append(allErrs, field.Invalid(fldPath, "(hidden)", "must not contain quotes"))
		return allErrs
	}
	if !strings.ContainsFunc(value, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
		return allErrs
	}
	// Also permit well-formed PEM CERTIFICATE bundles without preamble, headers, or trailing content.
	const (
		pemBegin = "-----BEGIN CERTIFICATE-----"
		pemEnd   = "-----END CERTIFICATE-----"
	)
	rest := []byte(value)
	parsedBlocks := 0
	for {
		trimmed := bytes.TrimSpace(rest)
		if len(trimmed) == 0 {
			break
		}
		firstLine, _, foundNL := bytes.Cut(trimmed, []byte("\n"))
		if !foundNL || !bytes.Equal(bytes.TrimRight(firstLine, " \t\r"), []byte(pemBegin)) {
			allErrs = append(allErrs, field.Invalid(fldPath, "(hidden)", "must be single-line base64 CA data or valid PEM CERTIFICATE blocks without whitespace/control injection"))
			return allErrs
		}
		endIdx := bytes.Index(trimmed, []byte(pemEnd))
		if endIdx < 0 || bytes.Contains(trimmed[len(firstLine):endIdx], []byte("-----")) {
			allErrs = append(allErrs, field.Invalid(fldPath, "(hidden)", "must be single-line base64 CA data or valid PEM CERTIFICATE blocks without whitespace/control injection"))
			return allErrs
		}
		endOfBlock := endIdx + len(pemEnd)
		block, trailing := pem.Decode(trimmed[:endOfBlock])
		if block == nil || block.Type != "CERTIFICATE" || len(block.Headers) > 0 || len(block.Bytes) == 0 || len(bytes.TrimSpace(trailing)) != 0 {
			allErrs = append(allErrs, field.Invalid(fldPath, "(hidden)", "must be single-line base64 CA data or valid PEM CERTIFICATE blocks without whitespace/control injection"))
			return allErrs
		}
		endRestLine, nextRest, _ := bytes.Cut(trimmed[endOfBlock:], []byte("\n"))
		if len(bytes.TrimSpace(endRestLine)) != 0 {
			allErrs = append(allErrs, field.Invalid(fldPath, "(hidden)", "must be single-line base64 CA data or valid PEM CERTIFICATE blocks without whitespace/control injection"))
			return allErrs
		}
		rest = nextRest
		parsedBlocks++
	}
	if parsedBlocks == 0 {
		allErrs = append(allErrs, field.Invalid(fldPath, "(hidden)", "must not contain whitespace or control characters"))
	}
	return allErrs
}
