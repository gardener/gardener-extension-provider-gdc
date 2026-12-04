// SPDX-FileCopyrightText: 2026 Google LLC
//
// SPDX-License-Identifier: Apache-2.0

package imagevector

import (
	"regexp"
	"strings"
	"testing"

	gardenerimagevector "github.com/gardener/gardener/pkg/utils/imagevector"
)

var sha256DigestPattern = regexp.MustCompile(`@sha256:[0-9a-f]{64}$`)

func TestImageVectorParsesCleanly(t *testing.T) {
	iv, _, err := gardenerimagevector.Read([]byte(imagesYAML))
	if err != nil {
		t.Fatalf("failed to read embedded images.yaml: %v", err)
	}
	if len(iv) == 0 {
		t.Fatal("expected non-empty image vector from images.yaml")
	}
	if len(ImageVector()) == 0 {
		t.Fatal("expected non-empty ImageVector()")
	}
}

func TestReleaseManagedImagesAreDigestPinned(t *testing.T) {
	iv := ImageVector()
	pinnedImages := []string{
		"cloud-controller-manager",
		"machine-controller-manager-provider-gdch",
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

func TestCSIOverwriteWithDigestPinning(t *testing.T) {
	base, _, err := gardenerimagevector.Read([]byte(imagesYAML))
	if err != nil {
		t.Fatalf("failed to read embedded images.yaml: %v", err)
	}

	const overwriteYAML = `images:
  - name: csi-driver
    repository: registry.example.com/gardener/csi-driver
    tag: v1.0.0@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
  - name: csi-provisioner
    repository: registry.example.com/gardener/csi-provisioner
    tag: sha256:fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210
`
	override, _, err := gardenerimagevector.Read([]byte(overwriteYAML))
	if err != nil {
		t.Fatalf("failed to read override YAML: %v", err)
	}

	merged := gardenerimagevector.MergeImageVectors(base, override)

	driver, err := merged.FindImage("csi-driver")
	if err != nil {
		t.Fatalf("FindImage(csi-driver) failed: %v", err)
	}
	wantDriver := "registry.example.com/gardener/csi-driver:v1.0.0@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	if got := driver.String(); got != wantDriver {
		t.Errorf("csi-driver = %q, want %q", got, wantDriver)
	}

	provisioner, err := merged.FindImage("csi-provisioner")
	if err != nil {
		t.Fatalf("FindImage(csi-provisioner) failed: %v", err)
	}
	wantProvisioner := "registry.example.com/gardener/csi-provisioner@sha256:fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
	if got := provisioner.String(); got != wantProvisioner {
		t.Errorf("csi-provisioner = %q, want %q", got, wantProvisioner)
	}
}
