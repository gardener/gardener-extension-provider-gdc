// SPDX-FileCopyrightText: 2026 Google LLC
//
// SPDX-License-Identifier: Apache-2.0

package imagevector

import (
	"regexp"
	"strings"
	"testing"

	gardenerimagevector "github.com/gardener/gardener/pkg/utils/imagevector"

	"github.com/gardener/gardener-extension-provider-gdc/pkg/gdc"
)

var sha256DigestPattern = regexp.MustCompile(`@sha256:[0-9a-f]{64}$`)

func TestReleaseManagedImagesAreDigestPinned(t *testing.T) {
	iv := ImageVector()
	pinnedImages := []string{
		"cloud-controller-manager",
		"machine-controller-manager-provider-gdch",
		gdc.CSIDriverImageName,
		gdc.CSIProvisionerImageName,
		gdc.CSIAttacherImageName,
		gdc.CSIResizerImageName,
		gdc.CSISnapshotterImageName,
		gdc.CSISnapshotControllerImageName,
		gdc.CSILivenessProbeImageName,
		gdc.CSINodeDriverRegistrarImageName,
	}

	for _, name := range pinnedImages {
		t.Run(name, func(t *testing.T) {
			img, err := iv.FindImage(name)
			if err != nil {
				t.Fatalf("FindImage(%q) failed: %v", name, err)
			}

			ref := img.String()
			if !sha256DigestPattern.MatchString(ref) {
				t.Errorf("image %q resolved to %q, which does not end with an immutable @sha256:<64-hex> digest", name, ref)
			}
			if strings.Contains(ref, ":@") || strings.Contains(ref, "::") || strings.Contains(ref, "@@") {
				t.Errorf("image %q resolved to malformed OCI reference %q", name, ref)
			}
		})
	}
}

func TestNoLatestTagInImageVector(t *testing.T) {
	iv, _, err := gardenerimagevector.Read([]byte(imagesYAML))
	if err != nil {
		t.Fatalf("failed to read embedded images.yaml: %v", err)
	}

	for _, src := range iv {
		if src.Tag != nil {
			tagWithoutDigest, _, _ := strings.Cut(*src.Tag, "@")
			if strings.EqualFold(tagWithoutDigest, "latest") {
				t.Errorf("image %q uses mutable tag %q", src.Name, *src.Tag)
			}
		}
		if src.Ref != nil {
			refWithoutDigest, _, _ := strings.Cut(*src.Ref, "@")
			if strings.HasSuffix(strings.ToLower(refWithoutDigest), ":latest") {
				t.Errorf("image %q uses mutable ref %q", src.Name, *src.Ref)
			}
		}
	}
}

// TestCSIImagesDefaultToGDCArtifactRegistry guards that every CSI image the charts
// need has a default in the GDC system artifact registry, so that none of them falls
// back to a placeholder or a development registry.
func TestCSIImagesDefaultToGDCArtifactRegistry(t *testing.T) {
	const csiRepositoryPrefix = "harbor.org.internal/library/kvcsi/"

	iv, _, err := gardenerimagevector.Read([]byte(imagesYAML))
	if err != nil {
		t.Fatalf("failed to read embedded images.yaml: %v", err)
	}

	csiImages := []string{
		gdc.CSIDriverImageName,
		gdc.CSIProvisionerImageName,
		gdc.CSIAttacherImageName,
		gdc.CSIResizerImageName,
		gdc.CSISnapshotterImageName,
		gdc.CSISnapshotControllerImageName,
		gdc.CSILivenessProbeImageName,
		gdc.CSINodeDriverRegistrarImageName,
	}

	for _, name := range csiImages {
		t.Run(name, func(t *testing.T) {
			img, err := iv.FindImage(name)
			if err != nil {
				t.Fatalf("FindImage(%q) failed: %v", name, err)
			}
			if img.Repository == nil || !strings.HasPrefix(*img.Repository, csiRepositoryPrefix) {
				t.Errorf("image %q resolved to %q, want a repository under %q", name, img.String(), csiRepositoryPrefix)
			}
			if img.Tag == nil || *img.Tag == "" {
				t.Errorf("image %q has no default tag", name)
			}
		})
	}
}
