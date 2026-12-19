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

package dnsrecord

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	extensionscontroller "github.com/gardener/gardener/extensions/pkg/controller"
	"github.com/gardener/gardener/extensions/pkg/controller/dnsrecord"
	extensionsv1alpha1 "github.com/gardener/gardener/pkg/apis/extensions/v1alpha1"
	reconcilerutils "github.com/gardener/gardener/pkg/controllerutils/reconciler"

	globalnetworkingv1 "github.com/googlecloudplatform/google-distributed-cloud-apis/pkg/apis/public/global/networking/v1"

	gdcclient "github.com/gardener/gardener-extension-provider-gdc/gdc/pkg/client"
	"github.com/gardener/gardener-extension-provider-gdc/pkg/cloudprofile"
	"github.com/gardener/gardener-extension-provider-gdc/pkg/gdc"
)

const (
	// requeueAfterOnProviderError is a value for RequeueAfter to be returned on provider errors
	// in order to prevent quick retries that could quickly exhaust the account rate limits in case of e.g.
	// configuration issues.
	requeueAfterOnProviderError = 30 * time.Second
)

type actuator struct {
	decoder             runtime.Decoder
	client              client.Client
	getClientAndProject func(ctx context.Context, c client.Client, orgClusterCfg *gdcclient.OrgClusterConfig, sr corev1.SecretReference, scheme *runtime.Scheme) (client.Client, string, error)
}

// NewActuator creates a new dnsrecord.Actuator.
func NewActuator(mgr manager.Manager) dnsrecord.Actuator {
	decoder := serializer.NewCodecFactory(mgr.GetScheme(), serializer.EnableStrict).UniversalDecoder()
	return &actuator{
		decoder:             decoder,
		client:              mgr.GetClient(),
		getClientAndProject: getDNSClientAndProject,
	}
}

// Reconcile reconciles the DNSRecord.
func (a *actuator) Reconcile(ctx context.Context, log logr.Logger, dns *extensionsv1alpha1.DNSRecord, cluster *extensionscontroller.Cluster) error {
	orgClusterCfg, err := a.resolveOrgClusterConfig(ctx, dns, cluster)
	if err != nil {
		return err
	}

	gdcClient, projectID, err := a.getClientAndProject(ctx, a.client, orgClusterCfg, dns.Spec.SecretRef, a.client.Scheme())
	if err != nil {
		return fmt.Errorf("failed to get gdcclient and project: %w", err)
	}

	// Determine DNS managed zone
	managedZone, err := getZone(ctx, log, dns, gdcClient, projectID)
	if err != nil {
		return fmt.Errorf("failed to get dns zone list for project %s: %w", projectID, err)
	}
	log.Info("Creating or updating DNS recordset", "managedZone", managedZone, "dnsName", dns.Spec.Name, "type", dns.Spec.RecordType, "rrdatas", dns.Spec.Values, "dnsrecord", gdc.ObjectName(dns))

	return createOrUpdateRRS(ctx, log, gdcClient, dns, managedZone, projectID)
}

// Delete deletes the DNSRecord.
func (a *actuator) Delete(ctx context.Context, log logr.Logger, dns *extensionsv1alpha1.DNSRecord, cluster *extensionscontroller.Cluster) error {
	orgClusterCfg, err := a.resolveOrgClusterConfig(ctx, dns, cluster)
	if err != nil {
		return err
	}

	gdcClient, projectID, err := a.getClientAndProject(ctx, a.client, orgClusterCfg, dns.Spec.SecretRef, a.client.Scheme())
	if err != nil {
		return fmt.Errorf("failed to get gdcclient and project: %w", err)
	}

	log.Info("Delete DNS recordset", "dnsName", dns.Spec.Name, "type", dns.Spec.RecordType, "rrdatas", dns.Spec.Values, "dnsrecord", gdc.ObjectName(dns))
	return deleteRRS(ctx, log, gdcClient, dns, projectID)
}

// ForceDelete deletes the DNSRecord.
func (a *actuator) ForceDelete(ctx context.Context, log logr.Logger, dns *extensionsv1alpha1.DNSRecord, cluster *extensionscontroller.Cluster) error {
	return a.Delete(ctx, log, dns, cluster)
}

// Restore restores the DNSRecord.
func (a *actuator) Restore(ctx context.Context, log logr.Logger, dns *extensionsv1alpha1.DNSRecord, cluster *extensionscontroller.Cluster) error {
	return nil
}

// Migrate migrates the DNSRecord.
func (a *actuator) Migrate(ctx context.Context, log logr.Logger, dns *extensionsv1alpha1.DNSRecord, cluster *extensionscontroller.Cluster) error {
	return a.Reconcile(ctx, log, dns, cluster)
}

// resolveOrgClusterConfig resolves the GDC global API endpoint and CA trust root.
// For Shoot DNSRecords backed by a GDC CloudProfile that sets both
// orgConfig.globalManagementAPI and orgConfig.caData, it uses these operator-managed
// values instead of trusting gdch-config from the tenant-editable DNS secret.
// Otherwise (CloudProfile without both fields, non-shoot DNSRecords, shoots on a
// different cloud provider) it reads gdch-config from dns.Spec.SecretRef, as before,
// and validates the URL and CA.
func (a *actuator) resolveOrgClusterConfig(ctx context.Context, dns *extensionsv1alpha1.DNSRecord, cluster *extensionscontroller.Cluster) (*gdcclient.OrgClusterConfig, error) {
	if cluster != nil && cluster.CloudProfile != nil && cluster.CloudProfile.Spec.ProviderConfig != nil && (cluster.CloudProfile.Spec.Type == "" || cluster.CloudProfile.Spec.Type == gdc.Type) {
		cp, err := cloudprofile.GetFromCluster(cluster, a.decoder)
		if err != nil {
			return nil, fmt.Errorf("failed to get cloud profile from cluster: %w", err)
		}
		if cp.OrgConfig != nil && cp.OrgConfig.GlobalManagementAPI != "" && cp.OrgConfig.CAData != "" {
			orgClusterCfg := &gdcclient.OrgClusterConfig{
				OrgClusterURL: cp.OrgConfig.GlobalManagementAPI,
				CAData:        cp.OrgConfig.CAData,
			}
			if err := validateOrgClusterConfig(orgClusterCfg); err != nil {
				return nil, fmt.Errorf("invalid cloud profile orgConfig: %w", err)
			}
			return orgClusterCfg, nil
		}
	}

	orgClusterCfg, err := gdc.GetGDCHConfigFromSecretReference(ctx, a.client, dns.Spec.SecretRef)
	if err != nil {
		return nil, err
	}
	if err := validateOrgClusterConfig(orgClusterCfg); err != nil {
		return nil, fmt.Errorf("invalid gdch-config in secret %s/%s: %w", dns.Spec.SecretRef.Namespace, dns.Spec.SecretRef.Name, err)
	}
	return orgClusterCfg, nil
}

func getZone(ctx context.Context, log logr.Logger, dns *extensionsv1alpha1.DNSRecord, gdcclient client.Client, project string) (string, error) {
	switch {
	case dns.Spec.Zone != nil && *dns.Spec.Zone != "":
		return *dns.Spec.Zone, nil
	case dns.Status.Zone != nil && *dns.Status.Zone != "":
		return *dns.Status.Zone, nil
	default:
		// The zone is not specified in the resource status or spec. Try to determine the zone by
		// getting all managed zones of the account and searching for the longest zone name that is a suffix of dns.spec.Name
		zones, err := getManagedDNSZones(ctx, gdcclient, project)
		if err != nil {
			return "", &reconcilerutils.RequeueAfterError{
				Cause:        fmt.Errorf("could not get DNS managed zones: %+v", err),
				RequeueAfter: requeueAfterOnProviderError,
			}
		}
		log.Info("Got DNS managed zones", "zones", zones, "dnsrecord", gdc.ObjectName(dns))
		zone := findZoneWithLongestSuffix(zones, dns.Spec.Name)
		if zone == "" {
			return "", fmt.Errorf("could not find DNS managed zone for name %s in zones %s", dns.Spec.Name, zones)
		}
		return zone, nil
	}
}

func getManagedDNSZones(ctx context.Context, gdcclient client.Client, project string) (map[string]string, error) {
	zones := make(map[string]string)

	managedZoneList := &globalnetworkingv1.ManagedDNSZoneList{}
	listOptions := client.InNamespace(project)
	if err := gdcclient.List(ctx, managedZoneList, listOptions); err != nil {
		return nil, fmt.Errorf("failed to list ManagedDNSZone in project %q: %v", project, err)
	}

	for _, zone := range managedZoneList.Items {
		dnsName := zone.Spec.DNSName
		zones[normalizeZoneName(zone.Name)] = dnsName
	}
	return zones, nil
}

// normalizeZoneName cleans up zone names by replacing escaped asterisks with literal
// ones and removing trailing dots
// Examples:
// zone1 := normalizeZoneName("\\052.example.com.")  // Output: *.example.com
// zone2 := normalizeZoneName("example.com.")     // Output: example.com
// zone3 := normalizeZoneName("example.com")      // Output: example.com
func normalizeZoneName(zoneName string) string {
	if strings.HasPrefix(zoneName, "\\052.") {
		zoneName = "*" + zoneName[4:]
	}
	if strings.HasSuffix(zoneName, ".") {
		return zoneName[:len(zoneName)-1]
	}
	return zoneName
}

// matchesDomain returns true if the given name matches or is a subdomain of the given domain.
func matchesDomain(name, domain string) bool {
	canonName := canonicalDNSName(name)
	canonDomain := canonicalDNSName(domain)
	if canonDomain == "" {
		return false
	}
	return canonName == canonDomain || strings.HasSuffix(canonName, "."+canonDomain)
}

// findZoneWithLongestSuffix returns the zone ID from the given zones map whose domain is the
// longest suffix matched by name. Equal-length ties are broken deterministically by sorting
// zone IDs in lexicographical order.
// If the given name doesn't match any of the zone domains in the given zones map, an empty string is returned.
func findZoneWithLongestSuffix(zones map[string]string, name string) string {
	zoneIDs := make([]string, 0, len(zones))
	for zoneID := range zones {
		zoneIDs = append(zoneIDs, zoneID)
	}
	sort.Strings(zoneIDs)

	longestDNSDomainLen := 0
	zoneWithLongestDomainSuffix := ""
	for _, zoneID := range zoneIDs {
		dnsDomain := zones[zoneID]
		canonDomain := canonicalDNSName(dnsDomain)
		if matchesDomain(name, dnsDomain) && len(canonDomain) > longestDNSDomainLen {
			longestDNSDomainLen = len(canonDomain)
			zoneWithLongestDomainSuffix = zoneID
		}
	}

	// the DNS zone in the ResourceRecordSet spec is the name of the ManagedZone CR / zoneID
	// See the ResourceRecordSetSpec definition at
	// https://github.com/GoogleCloudPlatform/google-distributed-cloud-apis/blob/main/pkg/apis/public/global/networking/v1/resourcerecordsetreplica_type.go
	return zoneWithLongestDomainSuffix
}

func resolveTTLSeconds(specTTL *int64) uint32 {
	if specTTL == nil || *specTTL <= 0 {
		return uint32(DNSDefaultTTL)
	}
	if *specTTL > dnsMaxTTL {
		return uint32(dnsMaxTTL)
	}
	return uint32(*specTTL) // #nosec G115 -- value is bounded in [1, dnsMaxTTL], which fits in uint32
}

// matchesResourceRecordSet reports whether rrs holds the given record name and type.
// The zone is not compared, so that a record whose zone changed is moved instead of rejected.
func matchesResourceRecordSet(rrs *globalnetworkingv1.ResourceRecordSet, dnsName, recordType string) bool {
	return canonicalDNSName(rrs.Spec.Name) == canonicalDNSName(dnsName) && strings.EqualFold(rrs.Spec.Type, recordType)
}

func createOrUpdateRRS(ctx context.Context, log logr.Logger, gdcclient client.Client, dns *extensionsv1alpha1.DNSRecord, managedZone, projectID string) error {
	recordType := string(dns.Spec.RecordType)
	hashedName := GetDNSRecordSetName(recordType, dns.Spec.Name)
	legacyName := legacyDNSRecordSetName(recordType, dns.Spec.Name)
	targetName := hashedName

	// Preserve existing pre-upgrade ResourceRecordSets when their name and type match this DNSRecord.
	// If a legacy ResourceRecordSet exists for a different record (e.g., apex vs wildcard),
	// leave it untouched and use the collision-safe hashed name.
	if legacyName != hashedName && len(validation.IsDNS1123Subdomain(legacyName)) == 0 {
		legacyRRS := &globalnetworkingv1.ResourceRecordSet{}
		err := gdcclient.Get(ctx, client.ObjectKey{Namespace: projectID, Name: legacyName}, legacyRRS)
		if err == nil {
			if matchesResourceRecordSet(legacyRRS, dns.Spec.Name, recordType) {
				if !legacyRRS.DeletionTimestamp.IsZero() {
					return &reconcilerutils.RequeueAfterError{
						Cause:        fmt.Errorf("legacy DNS recordset %s in project %s is terminating; waiting for deletion to complete before reconciling", legacyName, projectID),
						RequeueAfter: requeueAfterOnProviderError,
					}
				}
				targetName = legacyName
			}
		} else if !apierrors.IsNotFound(err) {
			return &reconcilerutils.RequeueAfterError{
				Cause:        fmt.Errorf("could not check legacy DNS recordset %s in project %s: %+v", legacyName, projectID, err),
				RequeueAfter: requeueAfterOnProviderError,
			}
		}
	}

	ttl := resolveTTLSeconds(dns.Spec.TTL)
	recordSet := &globalnetworkingv1.ResourceRecordSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      targetName,
			Namespace: projectID,
		},
	}

	resourceRecordSetSpec := globalnetworkingv1.ResourceRecordSetSpec{
		Name:       dns.Spec.Name,
		TTLSeconds: &ttl,
		Type:       recordType,
		RRData:     dns.Spec.Values,
		DNSZone:    managedZone,
	}
	if _, err := controllerutil.CreateOrUpdate(ctx, gdcclient, recordSet, func() error {
		// Fail closed if an existing ResourceRecordSet belongs to a different DNS record.
		if recordSet.ResourceVersion != "" || recordSet.UID != "" || recordSet.Spec.Name != "" || recordSet.Spec.Type != "" || recordSet.Spec.DNSZone != "" {
			if !matchesResourceRecordSet(recordSet, dns.Spec.Name, recordType) {
				return fmt.Errorf(
					"existing ResourceRecordSet %s/%s belongs to (name=%q, type=%q), refusing to overwrite with (name=%q, type=%q)",
					projectID, targetName,
					recordSet.Spec.Name, recordSet.Spec.Type,
					dns.Spec.Name, recordType,
				)
			}
			if !recordSet.DeletionTimestamp.IsZero() {
				return fmt.Errorf("DNS recordset %s/%s is terminating; waiting for deletion to complete before reconciling", projectID, targetName)
			}
		}
		recordSet.Spec = resourceRecordSetSpec
		return nil
	}); err != nil {
		return &reconcilerutils.RequeueAfterError{
			Cause:        fmt.Errorf("could not create or update DNS recordset in managed zone %s with name %s, type %s, and rrdatas %v: %+v", managedZone, dns.Spec.Name, dns.Spec.RecordType, dns.Spec.Values, err),
			RequeueAfter: requeueAfterOnProviderError,
		}
	}
	if targetName == hashedName {
		return nil
	}
	// After a rollback both names can exist. Keep the legacy one, which the previous version keeps
	// writing, and remove the hashed twin only now that the legacy one is up to date.
	return deleteMatchingRRS(ctx, log, gdcclient, projectID, hashedName, dns.Spec.Name, recordType, false)
}

func deleteRRS(ctx context.Context, log logr.Logger, gdcclient client.Client, dns *extensionsv1alpha1.DNSRecord, projectID string) error {
	recordType := string(dns.Spec.RecordType)
	hashedName := GetDNSRecordSetName(recordType, dns.Spec.Name)

	if err := deleteMatchingRRS(ctx, log, gdcclient, projectID, hashedName, dns.Spec.Name, recordType, true); err != nil {
		return err
	}

	legacyName := legacyDNSRecordSetName(recordType, dns.Spec.Name)
	if legacyName != hashedName && len(validation.IsDNS1123Subdomain(legacyName)) == 0 {
		if err := deleteMatchingRRS(ctx, log, gdcclient, projectID, legacyName, dns.Spec.Name, recordType, false); err != nil {
			return err
		}
	}

	return nil
}

func deleteMatchingRRS(
	ctx context.Context,
	log logr.Logger,
	gdcclient client.Client,
	projectID, rrsName, dnsName, recordType string,
	failOnMismatch bool,
) error {
	recordSet := &globalnetworkingv1.ResourceRecordSet{}
	key := client.ObjectKey{
		Name:      rrsName,
		Namespace: projectID,
	}
	if err := gdcclient.Get(ctx, key, recordSet); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return &reconcilerutils.RequeueAfterError{
			Cause:        fmt.Errorf("could not get DNS recordset with name %s in project %s: %+v", rrsName, projectID, err),
			RequeueAfter: requeueAfterOnProviderError,
		}
	}

	if !matchesResourceRecordSet(recordSet, dnsName, recordType) {
		if failOnMismatch {
			return fmt.Errorf(
				"refusing to delete ResourceRecordSet %s/%s: existing record (name=%q, type=%q) does not match DNSRecord (name=%q, type=%q)",
				projectID, rrsName,
				recordSet.Spec.Name, recordSet.Spec.Type,
				dnsName, recordType,
			)
		}
		log.Info(
			"Skipping deletion of ResourceRecordSet belonging to a different record",
			"resourceRecordSet", rrsName,
			"project", projectID,
			"existingName", recordSet.Spec.Name,
			"existingType", recordSet.Spec.Type,
			"existingZone", recordSet.Spec.DNSZone,
			"dnsName", dnsName,
			"recordType", recordType,
		)
		return nil
	}

	deleteOpts := []client.DeleteOption{}
	if recordSet.UID != "" {
		deleteOpts = append(deleteOpts, client.Preconditions{UID: &recordSet.UID})
	}
	if err := gdcclient.Delete(ctx, recordSet, deleteOpts...); err != nil && !apierrors.IsNotFound(err) {
		return &reconcilerutils.RequeueAfterError{
			Cause:        fmt.Errorf("could not delete DNS recordset with name %s in project %s: %+v", rrsName, projectID, err),
			RequeueAfter: requeueAfterOnProviderError,
		}
	}

	return nil
}

func getDNSClientAndProject(ctx context.Context, c client.Client, orgClusterCfg *gdcclient.OrgClusterConfig, sr corev1.SecretReference, scheme *runtime.Scheme) (client.Client, string, error) {
	serviceAccount, err := gdc.GetServiceAccountFromSecretReference(ctx, c, sr)
	if err != nil {
		return nil, "", err
	}

	if err := validateEndpointURL("service account token_uri", serviceAccount.TokenURI); err != nil {
		return nil, "", err
	}

	kubeclient, err := gdcclient.Get(orgClusterCfg, serviceAccount, scheme)
	if err != nil {
		return nil, "", fmt.Errorf("failed to create kubeClient: %w", err)
	}

	return kubeclient, serviceAccount.Project, nil
}
