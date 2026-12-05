// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"strings"
	"testing"
)

// Each case is a credential shape that previously survived the redactor. Every
// one fails without its pattern — these are the review's "5 of 7 survive".
func TestRedactorCoversCommonCredentialShapes(t *testing.T) {
	cases := []struct {
		name string
		body string
		leak []string
	}{
		{"aws secret by key name",
			`{"AWS_SECRET_ACCESS_KEY":"wJalrXUtnFEMIK7MDENGbPxRfiCYEXAMPLEKEY"}`,
			[]string{"wJalrXUtnFEMIK7MDENGbPxRfiCYEXAMPLEKEY"}},
		{"aws secret as argv",
			`AWS_SECRET_ACCESS_KEY=wJalrXUtnFEMIK7MDENGbPxRfiCYEXAMPLEKEY`,
			[]string{"wJalrXUtnFEMIK7MDENGbPxRfiCYEXAMPLEKEY"}},
		{"basic auth",
			`Authorization: Basic dXNlcjpzM2NyZXRwYXNz`,
			[]string{"dXNlcjpzM2NyZXRwYXNz"}},
		{"database url",
			`dsn=mysql://appuser:sup3rs3cret@db.example:3306/appdb`,
			[]string{"sup3rs3cret"}},
		{"argv password",
			`cli --password=sup3rs3cret --verbose`,
			[]string{"sup3rs3cret"}},
		{"generic secret key name",
			`{"db_passphrase":"sup3rs3cret"}`,
			[]string{"sup3rs3cret"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, count, err := redactPayload([]byte(tc.body))
			if err != nil {
				t.Fatalf("redactPayload: %v", err)
			}
			if count == 0 {
				t.Fatalf("no redaction applied to %s", tc.body)
			}
			for _, leak := range tc.leak {
				if strings.Contains(string(out), leak) {
					t.Fatalf("%q survived redaction: %s", leak, out)
				}
			}
		})
	}
}

// Non-secret content must still pass through byte-identical; over-redaction of
// ordinary review text would destroy the diagnostic this capture exists for.
func TestRedactorLeavesOrdinaryReviewTextAlone(t *testing.T) {
	body := []byte(`{"content":"The reviewer read six targets and found no defect."}`)
	out, count, err := redactPayload(body)
	if err != nil || count != 0 || string(out) != string(body) {
		t.Fatalf("ordinary text altered: count=%d out=%s", count, out)
	}
}
