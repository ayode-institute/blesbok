// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

// redaction_compound_7750_test.go — a compound
// JSON secret value must be masked as ONE span, so no element after the first can
// reach a durable payload capture.
//
// WHY THIS IS ITS OWN FILE. The finding survived the earlier redaction rounds
// because every rule measured the value from something that stopped early: a value
// regexp alternative stops at the first `]`/`}` (RE2 has no recursion), and a rule
// that requires a `"` after the separator never matches an array or object at all.
// `{"api_key":["alpha","hunter2"]}` was therefore written to the capture BYTE FOR
// BYTE, with zero redactions counted — measured before redactCompoundCredentialValues
// existed. The fixture the carry-forward names is the SECOND element, because that
// is exactly the element an extent that stops at the first one publishes.
//
// Every row asserts the secret is ABSENT as well as the marker count, so an output
// comparison that happens to pass cannot stand in for a redaction that happened.
package modelrouter

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// TestRedactPayloadMasksCompoundCredentialValues covers the array and object
// shapes under a credential-shaped key, including the second-element fixture the
// finding names, a third element, nesting, an element that carries a bracket of
// its own, and a multi-line value.
func TestRedactPayloadMasksCompoundCredentialValues(t *testing.T) {
	cases := []struct {
		name string
		body string
		// secret is carried by an element AFTER the first. It is the exact element
		// the pre-fix scan published.
		secret string
		// keep are non-secret fragments that must survive the mask untouched, so the
		// rule is pinned as "mask the value", not "mask the line".
		keep []string
	}{
		{
			name:   "array, second element is the secret",
			body:   `{"api_key":["alpha","hunter2"]}`,
			secret: "hunter2",
			keep:   []string{`"api_key":"[REDACTED:`},
		},
		{
			name:   "array, third element is the secret",
			body:   `{"token":["alpha","bravo","hunter2"]}`,
			secret: "hunter2",
			keep:   []string{`"token":"[REDACTED:`},
		},
		{
			name:   "object, second member value is the secret",
			body:   `{"credentials":{"user":"alpha","pass":"hunter2"}}`,
			secret: "hunter2",
			keep:   []string{`"credentials":"[REDACTED:`},
		},
		{
			name:   "nested array, the second array carries the secret",
			body:   `{"secret_key":[["alpha"],["hunter2"]]}`,
			secret: "hunter2",
			keep:   []string{`"secret_key":"[REDACTED:`},
		},
		{
			name:   "element containing a closing bracket",
			body:   `{"api_key":["al]pha","hunter2"]}`,
			secret: "hunter2",
			keep:   []string{`"api_key":"[REDACTED:`},
		},
		{
			name:   "escaped quote in an earlier element",
			body:   `{"api_key":["al\"pha","hunter2"]}`,
			secret: "hunter2",
			keep:   []string{`"api_key":"[REDACTED:`},
		},
		{
			name:   "multi-line array",
			body:   "{\n  \"api_key\": [\n    \"alpha\",\n    \"hunter2\"\n  ]\n}",
			secret: "hunter2",
			keep:   []string{`"api_key": "[REDACTED:`},
		},
		{
			name:   "sibling field after the compound value survives",
			body:   `{"api_key":["alpha","hunter2"],"model":"keep-me"}`,
			secret: "hunter2",
			keep:   []string{`"api_key":"[REDACTED:`, `"model":"keep-me"`},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, count, err := redactPayload([]byte(tc.body))
			if err != nil {
				t.Fatalf("redactPayload: %v", err)
			}
			if count == 0 {
				t.Fatalf("no redaction counted for %s", tc.body)
			}
			if strings.Contains(string(out), tc.secret) {
				t.Fatalf("%q survived redaction: %s", tc.secret, out)
			}
			if !strings.Contains(string(out), "[REDACTED:") {
				t.Fatalf("no marker written: %s", out)
			}
			for _, keep := range tc.keep {
				if !strings.Contains(string(out), keep) {
					t.Fatalf("redaction damaged %q: %s", keep, out)
				}
			}
			// The replacement is a JSON string, so a body that was valid JSON stays
			// valid JSON whatever shape its value had.
			if json.Valid([]byte(tc.body)) && !json.Valid(out) {
				t.Fatalf("redacted body is not valid JSON: %s", out)
			}
		})
	}
}

// Token-usage counts are measurements, not credentials. The credential-key
// rule matches any key containing "token", so the summary row's numeric
// tokenUsage object must be exempted without weakening the rule for any other
// value shape under the same key.
func TestRedactPayloadPreservesTokenUsageCounts(t *testing.T) {
	body := `{"tokenUsage":{"prompt":100,"cached":30,"completion":40,"reasoning":5},"note":"` + fixtureAWSKey + `"}`
	out, count, err := redactPayload([]byte(body))
	if err != nil {
		t.Fatalf("redactPayload: %v", err)
	}
	if count == 0 {
		t.Fatalf("the credential in the same body was not redacted: %s", out)
	}
	if strings.Contains(string(out), fixtureAWSKey) {
		t.Fatalf("aws key survived redaction: %s", out)
	}
	if !strings.Contains(string(out), `"tokenUsage":{"prompt":100,"cached":30,"completion":40,"reasoning":5}`) {
		t.Fatalf("numeric tokenUsage was redacted: %s", out)
	}
	if !json.Valid(out) {
		t.Fatalf("redacted body is not valid JSON: %s", out)
	}
	for _, negative := range []string{
		`{"tokenUsage":"hunter2secret"}`,
		`{"tokenUsage":{"prompt":"hunter2secret"}}`,
		`{"tokenUsage":{"secret":123}}`,
		`{"tokenUsage":[1,2,3]}`,
	} {
		out, count, err := redactPayload([]byte(negative))
		if err != nil {
			t.Fatalf("redactPayload(%s): %v", negative, err)
		}
		if count == 0 || strings.Contains(string(out), "hunter2secret") {
			t.Fatalf("non-count tokenUsage value survived redaction for %s: %s", negative, out)
		}
		if !json.Valid(out) {
			t.Fatalf("redacted body is not valid JSON for %s: %s", negative, out)
		}
	}
}

// TestRedactPayloadCompoundFailsClosed pins the two ways the value's END can be
// wrong, both in the fail-closed direction:
//
// - an UNTERMINATED value has no matching closer, so the rest of the body is a
// possible credential and is masked;
// - a value whose first element is the public `[REDACTED:…]` marker shape must not
// end at that marker's own `]`; a bare token after it says the value did not
// really end there.
func TestRedactPayloadCompoundFailsClosed(t *testing.T) {
	cases := []struct{ name, body, secret string }{
		{
			name:   "unterminated array masks the tail",
			body:   `{"api_key":["alpha","hunter2"`,
			secret: "hunter2",
		},
		{
			// The value's first element is the public marker SHAPE, so a scan that
			// trusted the `]` byte would end there and publish the tail. The key name
			// is deliberately outside the argv sweep's vocabulary: a key that sweep
			// already masks would make this row pass without the compound rule, and a
			// pin that cannot fail is not a pin.
			name:   "marker-shaped first element cannot end the mask early",
			body:   `{"credentials":[REDACTED]abcde}`,
			secret: "abcde",
		},
		{
			name:   "mismatched closer cannot end the mask early",
			body:   `{"api_key":["alpha"}]hunter2`,
			secret: "hunter2",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, _, err := redactPayload([]byte(tc.body))
			if err != nil {
				t.Fatalf("redactPayload: %v", err)
			}
			if strings.Contains(string(out), tc.secret) {
				t.Fatalf("%q survived redaction: %s", tc.secret, out)
			}
		})
	}
}

// TestRedactPayloadLeavesNonCredentialArraysExact is the other half of the rule: a
// compound rule keyed on the credential vocabulary must not become a blanket array
// scrubber. A request body's ordinary arrays are the diagnostic this capture
// exists for, and `max_completion_tokens` is a measurement, not a credential.
func TestRedactPayloadLeavesNonCredentialArraysExact(t *testing.T) {
	bodies := []string{
		`{"messages":[{"role":"user","content":"review this"}],"max_completion_tokens":32000}`,
		`{"tools":[{"type":"function","function":{"name":"read_file"}}]}`,
		`{"tags":["alpha","bravo"]}`,
	}
	for _, body := range bodies {
		out, count, err := redactPayload([]byte(body))
		if err != nil {
			t.Fatalf("redactPayload: %v", err)
		}
		if count != 0 {
			t.Fatalf("expected no redactions for %s, got %d", body, count)
		}
		if string(out) != body {
			t.Fatalf("non-secret body was altered:\n got %q\nwant %q", out, body)
		}
	}
}

// TestRedactPayloadKeyLikeTextInsideStringValueIsNotAKey pins the review
// finding: "compound scan treats escaped key-like text inside JSON strings as real
// keys". A key-like token that appears INSIDE a string value — which in JSON means
// every one of its quotes is escaped — is prose, not structure, so this rule must
// find no key and no value there and must return the body BYTE-IDENTICAL.
//
// Why it is worth its own case list: the escaped example is an ordinary thing for a
// captured request or response to carry (a prompt that quotes a JSON snippet, an
// error message that shows a config). Read as real structure it was worse than a
// missed redaction — the mask began at the `[` inside the string and ran to the end
// of the body, so every later field of the capture was LOST and the body stopped
// being valid JSON. Byte equality is the assertion precisely because both directions
// of the failure are visible there: an over-mask changes the bytes, and a mask of
// anything at all changes the count.
func TestRedactPayloadKeyLikeTextInsideStringValueIsNotAKey(t *testing.T) {
	cases := []struct{ name, body string }{
		{
			name: "escaped array example inside a string value",
			body: `{"note":"say \"api_key\": [\"decoy\"] now"}`,
		},
		{
			name: "escaped object example inside a string value",
			body: `{"content":"the \"password\": {\"k\":\"decoy\"} field is documented"}`,
		},
		{
			name: "escaped example with a sibling field after the string",
			body: `{"prompt":"set \"token\": [\"decoy\"] in config","model":"keep-me"}`,
		},
		{
			name: "escaped example inside an array element",
			body: `{"notes":["say \"api_key\": [\"decoy\"] now"]}`,
		},
		{
			name: "escaped example behind doubled backslashes",
			body: `{"note":"x \\\"api_key\\\": [\\\"decoy\\\"] y"}`,
		},
		{
			name: "string value ending in an escaped quote",
			body: `{"note":"the field is named \"api_key\", like \""}`,
		},
		{
			name: "SSE data line carrying the escaped example",
			body: `data: {"note":"say \"api_key\": [\"decoy\"] now"}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, count, err := redactPayload([]byte(tc.body))
			if err != nil {
				t.Fatalf("redactPayload: %v", err)
			}
			if count != 0 {
				t.Fatalf("text inside a string value was treated as a key (%d redactions): %s", count, out)
			}
			if string(out) != tc.body {
				t.Fatalf("body inside a string value was altered:\n got %q\nwant %q", out, tc.body)
			}
		})
	}
}

// TestRedactPayloadCompoundScanHandlesQuoteDenseBody guards the scan's SHAPE, not its
// output: the key locator walks the body once, advancing a window of unescaped quotes,
// so a quote-dense body costs one pass. The obvious implementation — re-measure a token
// from every quote position — is QUADRATIC, and a captured body is provider-influenced
// and may approach PayloadLimit, so a blowup here is a hang in the gateway's own
// redaction gate. The ceiling below is a magnitude check, not a microbenchmark: the
// linear scan measures ~2 ms and a quadratic one takes minutes, so the gap is thousands
// of times wide.
//
// WHAT THIS BODY CANNOT SEE: it ends at the shared unescaped quote, so every token
// measurement stops at EOF and costs O(1). A scan that shares one end quote across a
// run of escaped quotes therefore looks linear here no matter how it is written — see
// TestRedactPayloadCompoundScanDoesNotRescanWhitespacePerEscapedQuote for the whitespace
// suffix that exposes it.
func TestRedactPayloadCompoundScanHandlesQuoteDenseBody(t *testing.T) {
	body := strings.Repeat(`\"`, 1<<19) + `"`
	start := time.Now()
	out, count := redactCompoundCredentialValues(body)
	elapsed := time.Since(start)
	if count != 0 {
		t.Fatalf("count = %d; want 0 for a body with no credential key", count)
	}
	if out != body {
		t.Fatal("quote-dense body was altered")
	}
	if elapsed > 10*time.Second {
		t.Fatalf("quote-dense scan took %v; the key scan is no longer a single pass", elapsed)
	}
}

// The cost pin's shape and sizes. 1<<18 escaped quote pairs (512 KiB) share one
// unescaped quote as their token end, and 1<<17 spaces (128 KiB) are the suffix each of
// them re-scanned: a 640 KiB body, a hundredth of PayloadLimit, and no exotic input — a
// prompt that quotes a JSON document, an SSE frame carrying an indented one, or an
// echoed tool-call argument with padding all look like this.
const (
	escapedPairsForScanCost = 1 << 18
	whitespaceForScanCost   = 1 << 17
	// Wall-clock bound for the shape above. MEASURED on the pre-fix scan (a token
	// measured from every quote position): 31 s, ~8x this budget. The single-pass scan
	// measures ~0.5 ms (~a few ms under the race detector), so the budget is ~4 orders
	// of magnitude above the fixed cost and the pre-fix code cannot pass it. Do not
	// tighten it toward the fixed cost: this package IS run under -race by make.sh.
	scanCostBudget = 4 * time.Second
)

// TestRedactPayloadCompoundScanDoesNotRescanWhitespacePerEscapedQuote is the
// delta re-review finding's pin: "escaped quotes can trigger quadratic whitespace
// rescanning". A run of escaped quotes shares ONE unescaped quote as the end of its
// token, so an implementation that measures a token from every quote position paid
// skipJSONWhitespace over the same suffix once per escaped quote — quadratic in the
// product of the run length and the suffix. The sibling quote-dense test cannot see it
// because its body ends at that shared quote, which makes every measurement O(1).
//
// Correctness is asserted with the cost, for the same reason the other pins do it: a
// fast pass that stopped scanning (or that mangled the body) must not read as a fix.
// This body carries no credential key, so the required answer is BYTE-IDENTICAL with
// zero redactions counted.
func TestRedactPayloadCompoundScanDoesNotRescanWhitespacePerEscapedQuote(t *testing.T) {
	body := strings.Repeat(`\"`, escapedPairsForScanCost) + `"` +
		strings.Repeat(" ", whitespaceForScanCost) + `}`

	start := time.Now()
	out, count := redactCompoundCredentialValues(body)
	elapsed := time.Since(start)

	if count != 0 {
		t.Fatalf("count = %d; want 0 for a body with no credential key", count)
	}
	if out != body {
		t.Fatalf("body with no credential key was altered (%d -> %d bytes)", len(body), len(out))
	}
	if elapsed > scanCostBudget {
		t.Fatalf("scanning %d bytes took %v, budget is %s: the key scan is re-measuring the whitespace suffix after a shared end quote once per escaped quote (quadratic; see redactCompoundCredentialValues's note on the candidate start)",
			len(body), elapsed, scanCostBudget)
	}
	t.Logf("%d bytes scanned in %s (budget %s)", len(body), elapsed, scanCostBudget)
}

// TestCredentialKeyNamePatternRejectsRawQuoteInName pins the INVARIANT that makes the
// compound key scan linear: a name may not carry a raw `"`. That is what allows one
// candidate token per unescaped quote — the one starting at the preceding quote byte —
// because any earlier start spans an intervening quote and can never match. If this
// pattern ever admitted a raw quote, that single-candidate shortcut would start MISSING
// credentials, so the assumption is asserted here rather than left in a comment.
func TestCredentialKeyNamePatternRejectsRawQuoteInName(t *testing.T) {
	// Non-vacuity: the vocabulary still recognises the simplest credential key.
	if !credentialKeyNamePattern.MatchString(`"api_key"`) {
		t.Fatal(`credentialKeyNamePattern no longer matches "api_key"; the vocabulary itself changed`)
	}
	for _, token := range []string{
		`"a"api_key"`,
		`"api_key"x"`,
		`"token":"api_key"`,
	} {
		if credentialKeyNamePattern.MatchString(token) {
			t.Fatalf("credentialKeyNamePattern accepted %q, which carries a raw quote in its interior: the scan's one-candidate-per-end-quote shortcut would now miss keys", token)
		}
	}
}

// TestRedactPayloadMasksPropositionedCompoundValueBesideEscapedExample is the
// finding's other half: making the scan respect string boundaries must not cost the
// redaction it exists for. One body carries BOTH an escaped key-like example (which
// must survive untouched) and a real compound credential (every element of which
// must be masked), so neither direction can regress unnoticed.
func TestRedactPayloadMasksPropositionedCompoundValueBesideEscapedExample(t *testing.T) {
	body := `{"note":"the \"api_key\": [\"decoy\"] example","api_key":["alpha","hunter2"],"model":"keep-me"}`
	out, count, err := redactPayload([]byte(body))
	if err != nil {
		t.Fatalf("redactPayload: %v", err)
	}
	if count != 1 {
		t.Fatalf("count = %d; want exactly the one real compound value", count)
	}
	if strings.Contains(string(out), "hunter2") {
		t.Fatalf("second element of the real credential survived: %s", out)
	}
	// The escaped example is diagnostic text: it must come through untouched, decoy
	// included, or this rule is scrubbing string CONTENT it cannot judge.
	if !strings.Contains(string(out), `\"api_key\": [\"decoy\"]`) {
		t.Fatalf("escaped example inside the string was damaged: %s", out)
	}
	if !strings.Contains(string(out), `"api_key":"[REDACTED:`) {
		t.Fatalf("real compound value was not masked: %s", out)
	}
	if !strings.Contains(string(out), `"model":"keep-me"`) {
		t.Fatalf("sibling field after the credential was damaged: %s", out)
	}
	if !json.Valid(out) {
		t.Fatalf("redacted body is not valid JSON: %s", out)
	}
}

// TestRedactPayloadKeyLikeTextInsideStringValueKeepsProseFailClosed pins the
// direction the token rule must NOT be traded away for. A body whose quotes do not
// pair the way JSON pairs them — free text, a truncated or hand-edited document —
// can still carry a real credential field, and a scan that trusted a quote it cannot
// confirm as a string boundary would lose it. Both rows below put a real credential
// behind a quote that only looks structural.
func TestRedactPayloadKeyLikeTextInsideStringValueKeepsProseFailClosed(t *testing.T) {
	bodies := []string{
		// The stray quote pairs with the key's own opening quote, so a scan that
		// entered a string at it would never see the key.
		`oops "unclosed then {"api_key":["alpha","hunter2"]}`,
		// The key's opening quote is escaped, which is exactly how an escaped quote
		// looks; skipping it as "not a token" would lose the credential.
		`x\"api_key": ["alpha","hunter2"]`,
	}
	for _, body := range bodies {
		out, count, err := redactPayload([]byte(body))
		if err != nil {
			t.Fatalf("redactPayload: %v", err)
		}
		if count == 0 {
			t.Fatalf("a quote that is not a string boundary hid a real credential field: %s", body)
		}
		if strings.Contains(string(out), "hunter2") {
			t.Fatalf("second element of the credential survived for %s: %s", body, out)
		}
	}
}
