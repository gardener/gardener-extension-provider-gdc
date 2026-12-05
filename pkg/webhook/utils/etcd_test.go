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

package utils

import (
	"context"
	"strings"
	"testing"

	druidv1alpha1 "github.com/gardener/etcd-druid/api/core/v1alpha1"
	extensionsv1alpha1 "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/gardener/gardener-extension-provider-gdc/pkg/gdc"
)

func TestEnsureETCDBackup_Success(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = druidv1alpha1.AddToScheme(scheme)
	_ = extensionsv1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	ctx := context.Background()

	backupBuckets := []runtime.Object{
		&extensionsv1alpha1.BackupBucket{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "garden-backup-bucket",
				Annotations: map[string]string{gdc.FullyQualifiedBucketNameAnnotationKey: "fq-garden-bucket-name"},
			},
		},
		&extensionsv1alpha1.BackupBucket{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "prod",
				Annotations: map[string]string{gdc.FullyQualifiedBucketNameAnnotationKey: "fq-prod"},
			},
		},
		&extensionsv1alpha1.BackupBucket{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "prod-dr",
				Annotations: map[string]string{gdc.FullyQualifiedBucketNameAnnotationKey: "fq-prod-dr"},
			},
		},
		&extensionsv1alpha1.BackupBucket{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "shoot-backup-bucket",
				Annotations: map[string]string{gdc.FullyQualifiedBucketNameAnnotationKey: "fq-shoot-backup-name"},
			},
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(backupBuckets...).Build()

	t.Run("exact name match and idempotent FQN annotation match", func(t *testing.T) {
		var provider druidv1alpha1.StorageProvider = "gdch"
		etcd := &druidv1alpha1.Etcd{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "etcd-main",
				Namespace: "shoot--garden--test",
			},
			Spec: druidv1alpha1.EtcdSpec{
				Backup: druidv1alpha1.BackupSpec{
					Store: &druidv1alpha1.StoreSpec{
						Container: ptr.To("shoot-backup-bucket"),
						Provider:  &provider,
					},
				},
			},
		}

		if err := EnsureETCDBackup(ctx, c, logr.Discard(), etcd); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		expectedContainer := "fq-shoot-backup-name"
		var expectedProvider druidv1alpha1.StorageProvider = "aws"
		if *etcd.Spec.Backup.Store.Container != expectedContainer {
			t.Errorf("container = %v, want %v", *etcd.Spec.Backup.Store.Container, expectedContainer)
		}
		if *etcd.Spec.Backup.Store.Provider != expectedProvider {
			t.Errorf("provider = %v, want %v", *etcd.Spec.Backup.Store.Provider, expectedProvider)
		}

		// Verify idempotency on update when Container is already mutated to the FQN
		if err := EnsureETCDBackup(ctx, c, logr.Discard(), etcd); err != nil {
			t.Fatalf("unexpected error on update: %v", err)
		}
		if *etcd.Spec.Backup.Store.Container != expectedContainer {
			t.Errorf("container on update = %v, want %v", *etcd.Spec.Backup.Store.Container, expectedContainer)
		}
	})

	t.Run("selects exact bucket even when shorter substring bucket sorts first", func(t *testing.T) {
		var provider druidv1alpha1.StorageProvider = "gdch"
		etcd := &druidv1alpha1.Etcd{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "etcd-main",
				Namespace: "shoot--garden--dr",
			},
			Spec: druidv1alpha1.EtcdSpec{
				Backup: druidv1alpha1.BackupSpec{
					Store: &druidv1alpha1.StoreSpec{
						Container: ptr.To("prod-dr"),
						Provider:  &provider,
					},
				},
			},
		}

		if err := EnsureETCDBackup(ctx, c, logr.Discard(), etcd); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if *etcd.Spec.Backup.Store.Container != "fq-prod-dr" {
			t.Errorf("container = %q, want %q", *etcd.Spec.Backup.Store.Container, "fq-prod-dr")
		}
	})

	t.Run("no-op when backup store is nil", func(t *testing.T) {
		etcd := &druidv1alpha1.Etcd{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "etcd-main",
				Namespace: "shoot--garden--nostore",
			},
		}
		if err := EnsureETCDBackup(ctx, c, logr.Discard(), etcd); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}

func TestEnsureETCDBackup_Errors(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = druidv1alpha1.AddToScheme(scheme)
	_ = extensionsv1alpha1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	ctx := context.Background()

	tests := []struct {
		name              string
		container         *string
		backupBuckets     []runtime.Object
		expectErrContains string
	}{
		{
			name:      "nil container returns error without panicking",
			container: nil,
			backupBuckets: []runtime.Object{
				&extensionsv1alpha1.BackupBucket{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "prod",
						Annotations: map[string]string{gdc.FullyQualifiedBucketNameAnnotationKey: "fq-prod"},
					},
				},
			},
			expectErrContains: "backup store container is empty",
		},
		{
			name:      "empty container returns error instead of matching all buckets",
			container: ptr.To(""),
			backupBuckets: []runtime.Object{
				&extensionsv1alpha1.BackupBucket{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "prod",
						Annotations: map[string]string{gdc.FullyQualifiedBucketNameAnnotationKey: "fq-prod"},
					},
				},
			},
			expectErrContains: "backup store container is empty",
		},
		{
			name:      "substring-only container does not match longer bucket name",
			container: ptr.To("prod"),
			backupBuckets: []runtime.Object{
				&extensionsv1alpha1.BackupBucket{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "prod-dr",
						Annotations: map[string]string{gdc.FullyQualifiedBucketNameAnnotationKey: "fq-prod-dr"},
					},
				},
			},
			expectErrContains: "no matching backup bucket found",
		},
		{
			name:      "superstring-only container does not match shorter bucket name",
			container: ptr.To("prod-dr"),
			backupBuckets: []runtime.Object{
				&extensionsv1alpha1.BackupBucket{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "prod",
						Annotations: map[string]string{gdc.FullyQualifiedBucketNameAnnotationKey: "fq-prod"},
					},
				},
			},
			expectErrContains: "no matching backup bucket found",
		},
		{
			name:      "multiple matching backup buckets returns error",
			container: ptr.To("shared-fqn"),
			backupBuckets: []runtime.Object{
				&extensionsv1alpha1.BackupBucket{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "bucket-b",
						Annotations: map[string]string{gdc.FullyQualifiedBucketNameAnnotationKey: "shared-fqn"},
					},
				},
				&extensionsv1alpha1.BackupBucket{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "bucket-a",
						Annotations: map[string]string{gdc.FullyQualifiedBucketNameAnnotationKey: "shared-fqn"},
					},
				},
			},
			expectErrContains: "multiple matching backup buckets (bucket-a, bucket-b)",
		},
		{
			name:      "name matching one bucket and FQN annotation matching another returns error",
			container: ptr.To("bucket-a"),
			backupBuckets: []runtime.Object{
				&extensionsv1alpha1.BackupBucket{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "bucket-a",
						Annotations: map[string]string{gdc.FullyQualifiedBucketNameAnnotationKey: "fq-bucket-a"},
					},
				},
				&extensionsv1alpha1.BackupBucket{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "bucket-b",
						Annotations: map[string]string{gdc.FullyQualifiedBucketNameAnnotationKey: "bucket-a"},
					},
				},
			},
			expectErrContains: "multiple matching backup buckets (bucket-a, bucket-b)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(tt.backupBuckets...).Build()
			var provider druidv1alpha1.StorageProvider = "gdch"
			etcd := &druidv1alpha1.Etcd{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "etcd-main",
					Namespace: "shoot--garden--test",
				},
				Spec: druidv1alpha1.EtcdSpec{
					Backup: druidv1alpha1.BackupSpec{
						Store: &druidv1alpha1.StoreSpec{
							Container: tt.container,
							Provider:  &provider,
						},
					},
				},
			}

			err := EnsureETCDBackup(ctx, c, logr.Discard(), etcd)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tt.expectErrContains)
			}
			if !strings.Contains(err.Error(), tt.expectErrContains) {
				t.Errorf("error = %q, want error containing %q", err.Error(), tt.expectErrContains)
			}
		})
	}
}
