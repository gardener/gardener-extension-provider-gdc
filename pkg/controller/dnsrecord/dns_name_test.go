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
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/validation"
)

func TestGetDNSRecordSetName(t *testing.T) {
	tests := []struct {
		name       string
		recordType string
		recordName string
		wantPrefix string
	}{
		{
			name:       "valid record name",
			recordType: "A",
			recordName: "mydns.org",
			wantPrefix: "a-mydns.org-",
		},
		{
			name:       "valid wildcard record name",
			recordType: "TXT",
			recordName: "*.wildcard.org",
			wantPrefix: "txt-wildcard.org-",
		},
		{
			name:       "invalid wildcard record name produces valid DNS-1123 subdomain",
			recordType: "TXT",
			recordName: "wildcard.*.org",
			wantPrefix: "txt-wildcard.org-",
		},
		{
			name:       "record name with underscore",
			recordType: "TXT",
			recordName: "_acme-challenge.mydns.org",
			wantPrefix: "txt-acme-challenge.mydns.org-",
		},
		{
			name:       "record name with leading hyphen",
			recordType: "TXT",
			recordName: "-acme-challenge.mydns.org",
			wantPrefix: "txt-acme-challenge.mydns.org-",
		},
		{
			name:       "uppercase characters converted to lowercase",
			recordType: "A",
			recordName: "MYDNS.ORG",
			wantPrefix: "a-mydns.org-",
		},
		{
			name:       "trailing root dot stripped",
			recordType: "A",
			recordName: "mydns.org.",
			wantPrefix: "a-mydns.org-",
		},
		{
			name:       "multiple consecutive invalid characters replaced with single hyphen",
			recordType: "A",
			recordName: "my$$$dns.org",
			wantPrefix: "a-my-dns.org-",
		},
		{
			name:       "leading and trailing hyphens in labels trimmed",
			recordType: "A",
			recordName: "-mydns-.org",
			wantPrefix: "a-mydns.org-",
		},
		{
			name:       "dots are preserved in domain name",
			recordType: "A",
			recordName: "sub.sub.mydns.org",
			wantPrefix: "a-sub.sub.mydns.org-",
		},
		{
			name:       "long domain name truncated within 63 chars",
			recordType: "CNAME",
			recordName: "very-long-subdomain-name.with-many-labels.and-extra-segments.example.com",
			wantPrefix: "cname-very-long-subdomain-name.with-many-labels.and-ex-",
		},
		{
			name:       "truncation boundary on dot trimmed cleanly",
			recordType: "A",
			recordName: strings.Repeat("a", 51) + ".example.com",
			wantPrefix: "a-" + strings.Repeat("a", 51) + "-",
		},
		{
			name:       "truncation boundary on hyphen trimmed cleanly",
			recordType: "A",
			recordName: strings.Repeat("a", 51) + "-b.example.com",
			wantPrefix: "a-" + strings.Repeat("a", 51) + "-",
		},
		{
			name:       "degenerate empty name falls back to type and hash",
			recordType: "A",
			recordName: "***",
			wantPrefix: "a-",
		},
		{
			name:       "empty type and name falls back to rrs prefix",
			recordType: "",
			recordName: "",
			wantPrefix: "rrs-",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := GetDNSRecordSetName(tt.recordType, tt.recordName)
			if len(got) > maxRRSNameLength {
				t.Errorf("GetDNSRecordSetName(%q, %q) length = %d, want <= %d (got %q)", tt.recordType, tt.recordName, len(got), maxRRSNameLength, got)
			}
			if errs := validation.IsDNS1123Subdomain(got); len(errs) > 0 {
				t.Errorf("GetDNSRecordSetName(%q, %q) = %q is not a valid DNS-1123 subdomain: %v", tt.recordType, tt.recordName, got, errs)
			}
			wantHash := dnsRecordSetHash(tt.recordType, tt.recordName)
			want := tt.wantPrefix + wantHash
			if got != want {
				t.Errorf("GetDNSRecordSetName(%q, %q) = %q, want %q", tt.recordType, tt.recordName, got, want)
			}
		})
	}
}

func TestGetDNSRecordSetNameCollisionAvoidance(t *testing.T) {
	distinctPairs := []struct {
		name               string
		typeA, recordNameA string
		typeB, recordNameB string
	}{
		{
			name:        "wildcard vs apex A record",
			typeA:       "A",
			recordNameA: "*.example.com",
			typeB:       "A",
			recordNameB: "example.com",
		},
		{
			name:        "wildcard vs apex TXT record",
			typeA:       "TXT",
			recordNameA: "*.wildcard.org",
			typeB:       "TXT",
			recordNameB: "wildcard.org",
		},
		{
			name:        "underscore vs hyphen prefix",
			typeA:       "TXT",
			recordNameA: "_acme-challenge.example.com",
			typeB:       "TXT",
			recordNameB: "-acme-challenge.example.com",
		},
		{
			name:        "underscore vs plain label",
			typeA:       "TXT",
			recordNameA: "_acme-challenge.example.com",
			typeB:       "TXT",
			recordNameB: "acme-challenge.example.com",
		},
		{
			name:        "interior wildcard vs apex",
			typeA:       "TXT",
			recordNameA: "wildcard.*.org",
			typeB:       "TXT",
			recordNameB: "wildcard.org",
		},
		{
			name:        "different record types for same domain",
			typeA:       "A",
			recordNameA: "example.com",
			typeB:       "TXT",
			recordNameB: "example.com",
		},
		{
			name:        "long names sharing identical truncated prefix",
			typeA:       "A",
			recordNameA: "very-long-shared-prefix-subdomain-1234567890-abcdefghi.alpha.example.com",
			typeB:       "A",
			recordNameB: "very-long-shared-prefix-subdomain-1234567890-abcdefghi.beta.example.com",
		},
	}

	for _, tt := range distinctPairs {
		t.Run(tt.name, func(t *testing.T) {
			nameA := GetDNSRecordSetName(tt.typeA, tt.recordNameA)
			nameB := GetDNSRecordSetName(tt.typeB, tt.recordNameB)
			if nameA == nameB {
				t.Errorf("expected distinct ResourceRecordSet names for (%q, %q) and (%q, %q), both mapped to %q",
					tt.typeA, tt.recordNameA, tt.typeB, tt.recordNameB, nameA)
			}
			for _, candidate := range []string{nameA, nameB} {
				if len(candidate) > maxRRSNameLength {
					t.Errorf("name %q exceeds max length %d", candidate, maxRRSNameLength)
				}
				if errs := validation.IsDNS1123Subdomain(candidate); len(errs) > 0 {
					t.Errorf("name %q is not a valid DNS-1123 subdomain: %v", candidate, errs)
				}
			}
		})
	}
}

func TestGetDNSRecordSetNameCanonicalEquivalence(t *testing.T) {
	base := GetDNSRecordSetName("A", "mydns.org")
	equivalents := []struct {
		recordType string
		recordName string
	}{
		{"a", "mydns.org"},
		{"A", "MYDNS.ORG"},
		{"A", "mydns.org."},
		{"a", "MYDNS.ORG."},
	}
	for _, eq := range equivalents {
		if got := GetDNSRecordSetName(eq.recordType, eq.recordName); got != base {
			t.Errorf("GetDNSRecordSetName(%q, %q) = %q, want %q", eq.recordType, eq.recordName, got, base)
		}
	}
}

func TestLegacyDNSRecordSetName(t *testing.T) {
	tests := []struct {
		recordType string
		recordName string
		want       string
	}{
		{"A", "mydns.org", "a-mydns.org"},
		{"TXT", "*.wildcard.org", "txt-wildcard.org"},
		{"TXT", "_acme-challenge.mydns.org", "txt--acme-challenge.mydns.org"},
		{"A", "MYDNS.ORG", "a-mydns.org"},
	}

	for _, tt := range tests {
		if got := legacyDNSRecordSetName(tt.recordType, tt.recordName); got != tt.want {
			t.Errorf("legacyDNSRecordSetName(%q, %q) = %q, want %q", tt.recordType, tt.recordName, got, tt.want)
		}
	}
}
