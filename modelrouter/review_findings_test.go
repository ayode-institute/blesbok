// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// A PEM private key must be redacted as a WHOLE block. Redacting only the BEGIN
// line left the key body in clear inside the captured payload.
func TestRedactPayloadRemovesWholePEMBlock(t *testing.T) {
	body := []byte("cfg:\n-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEAsecretbody\n-----END RSA PRIVATE KEY-----\n")
	out, count, err := redactPayload(body)
	if err != nil {
		t.Fatalf("redactPayload: %v", err)
	}
	if count == 0 {
		t.Fatal("no redaction applied")
	}
	for _, leak := range []string{"MIIEowIBAAKCAQEAsecretbody", "BEGIN RSA PRIVATE KEY"} {
		if strings.Contains(string(out), leak) {
			t.Fatalf("%q survived redaction: %s", leak, out)
		}
	}
}

// A credential value containing a JSON escape must still be matched; the old
// value pattern excluded backslashes and skipped such values entirely.
func TestRedactPayloadRedactsEscapedJSONValue(t *testing.T) {
	body := []byte(`{"apiKey":"sk-abc\/defghijklmnop"}`)
	out, count, err := redactPayload(body)
	if err != nil {
		t.Fatalf("redactPayload: %v", err)
	}
	if count == 0 {
		t.Fatal("escaped credential value was not redacted")
	}
	if strings.Contains(string(out), "defghijklmnop") {
		t.Fatalf("escaped value survived: %s", out)
	}
}

// A mixed outcome must stay RETRYABLE. One empty completion plus one transient
// provider failure is not proof that retrying cannot work; only an exhaustion
// where EVERY attempt delivered nothing is a permanent refusal.
func TestMixedOutcomeStaysRetryable(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	emptyUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(framingOnlyStream))
	}))
	t.Cleanup(emptyUpstream.Close)
	brokenUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(brokenUpstream.Close)

	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", emptyUpstream.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", brokenUpstream.URL, 1)
	router := NewRouter(mustParse(t, doc))

	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("err = %v; want *ExhaustedError", err)
	}
	if exhausted.EmptyCompletion {
		t.Fatal("a mixed outcome was marked non-retryable; the caller would be told not to retry a transient failure")
	}
}
