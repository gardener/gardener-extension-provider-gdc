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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"strings"
)

const (
	// DNSDefaultTTL is the default TTL in seconds for DNS records.
	DNSDefaultTTL = 300
	// dnsMaxTTL is the maximum TTL in seconds accepted by the GDC ResourceRecordSet API.
	dnsMaxTTL = 2000000000
	// maxRRSNameLength keeps generated ResourceRecordSet names within Kubernetes
	// DNS-1123 label and subdomain length bounds.
	maxRRSNameLength = 63
	// rrsHashHexLength is the length of the truncated hex-encoded SHA-256 suffix.
	rrsHashHexLength = 8
)

// invalidCharsRegex matches one or more consecutive characters that were replaced
// by the legacy ResourceRecordSet name generator.
var invalidCharsRegex = regexp.MustCompile(`[^a-z0-9-.]+`)

// nonLabelCharsRegex matches characters not permitted inside a DNS-1123 label.
var nonLabelCharsRegex = regexp.MustCompile(`[^a-z0-9-]+`)

// nonAlnumRegex matches characters other than lowercase ASCII letters and digits.
var nonAlnumRegex = regexp.MustCompile(`[^a-z0-9]+`)

// canonicalDNSName normalizes a DNS name to lowercase without a single trailing root dot,
// preserving leading wildcard prefixes ("*.") and underscore/hyphen distinctions.
func canonicalDNSName(name string) string {
	return strings.ToLower(strings.TrimSuffix(name, "."))
}

// dnsRecordSetHash computes a deterministic 8-hex-character SHA-256 prefix over the
// canonical record type and DNS name so distinct names (such as wildcard vs apex or
// underscore vs hyphen) never collapse to the same ResourceRecordSet name.
func dnsRecordSetHash(recordType, name string) string {
	sum := sha256.Sum256([]byte(strings.ToLower(recordType) + "\x00" + canonicalDNSName(name)))
	return hex.EncodeToString(sum[:])[:rrsHashHexLength]
}

// GetDNSRecordSetName generates a collision-safe, valid Kubernetes DNS-1123 ResourceRecordSet
// name (at most 63 characters) from a record type and a DNS name.
//
// The generated name has the form "<lowercase-type>-<sanitized-name>-<sha256[:8]>", where the
// hash input is "<lowercase-type>\x00<lowercase-name-without-trailing-dot>". This preserves
// the distinction between wildcard ("*.example.com") and apex ("example.com") records as well
// as underscore ("_acme-challenge.example.com") and hyphen ("-acme-challenge.example.com")
// records while keeping the object name readable and bounded in length.
func GetDNSRecordSetName(recordType string, name string) string {
	hash := dnsRecordSetHash(recordType, name)

	sanitizedType := nonAlnumRegex.ReplaceAllString(strings.ToLower(recordType), "")
	trimmedName := strings.TrimPrefix(canonicalDNSName(name), "*.")

	rawLabels := strings.Split(trimmedName, ".")
	sanitizedLabels := make([]string, 0, len(rawLabels))
	for _, rawLabel := range rawLabels {
		label := nonLabelCharsRegex.ReplaceAllString(rawLabel, "-")
		label = strings.Trim(label, "-")
		if label != "" {
			sanitizedLabels = append(sanitizedLabels, label)
		}
	}
	sanitizedName := strings.Join(sanitizedLabels, ".")

	var prefix string
	switch {
	case sanitizedType != "" && sanitizedName != "":
		prefix = sanitizedType + "-" + sanitizedName
	case sanitizedType != "":
		prefix = sanitizedType
	case sanitizedName != "":
		prefix = sanitizedName
	default:
		prefix = "rrs"
	}

	maxPrefixLen := maxRRSNameLength - 1 - rrsHashHexLength
	if len(prefix) > maxPrefixLen {
		prefix = prefix[:maxPrefixLen]
	}
	prefix = strings.TrimRight(prefix, "-.")
	if prefix == "" {
		prefix = "rrs"
	}

	return prefix + "-" + hash
}

// legacyDNSRecordSetName generates the unhashed ResourceRecordSet name produced by
// earlier versions of the extension. It is retained only to adopt and clean up
// pre-existing ResourceRecordSet objects whose spec matches the DNSRecord.
func legacyDNSRecordSetName(recordType string, name string) string {
	objName := fmt.Sprintf("%s-%s", recordType, strings.TrimPrefix(name, "*."))
	return invalidCharsRegex.ReplaceAllString(strings.ToLower(objName), "-")
}
