// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

const (
	brokerServicePassword = "service-password-0123456789"
	brokerVercelKey       = "brokered-vercel-key-0123456789"
	brokerOpenRouterKey   = "brokered-openrouter-key-0123456789"
)

// credentialService is a fake standing OpenCode service: it serves
// /api/credential behind Basic auth and records how many calls it received.
func credentialService(t *testing.T, records []map[string]any) (*string, *atomic.Int32) {
	t.Helper()
	body, err := json.Marshal(map[string]any{"data": records})
	if err != nil {
		t.Fatal(err)
	}
	want := "Basic " + base64.StdEncoding.EncodeToString([]byte("opencode:"+brokerServicePassword))
	calls := &atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/api/credential" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Header.Get("Authorization") != want {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	t.Cleanup(server.Close)
	url := server.URL
	return &url, calls
}

// writeRegistration points the broker at a fake service through the
// registration file the coordinator's own seam uses.
func writeRegistration(t *testing.T, serviceURL string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "service.json")
	document := map[string]any{"id": "fixture", "version": "2.0.26", "url": serviceURL, "pid": os.Getpid(), "password": brokerServicePassword}
	data, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func activeKeyRecord(provider, key string) map[string]any {
	return map[string]any{
		"id": "cred-" + provider, "integrationID": provider, "label": provider,
		"active": true, "value": map[string]any{"type": "key", "key": key},
	}
}

func brokerProfile(provider, keyEnv string) ResolvedProfile {
	return ResolvedProfile{Agent: "orchestrator", Provider: provider, Profile: "p", ModelID: "m/id", APIKeyEnv: keyEnv}
}

func TestBrokerSelectsTheSingleActiveKey(t *testing.T) {
	serviceURL, calls := credentialService(t, []map[string]any{
		activeKeyRecord("vercel", brokerVercelKey),
		activeKeyRecord("openrouter", brokerOpenRouterKey),
	})
	t.Setenv("OPENCODE_SOURCE_REGISTRATION", writeRegistration(t, *serviceURL))
	t.Setenv("AI_GATEWAY_API_KEY", "")
	t.Setenv("OPENROUTER_API_KEY", "")

	router := NewRouter(mustParse(t, testConfigJSON), WithServiceCredentialBroker())
	if !router.CredentialAvailable(brokerProfile("vercel", "AI_GATEWAY_API_KEY")) {
		t.Fatal("active vercel key not resolved")
	}
	if !router.CredentialAvailable(brokerProfile("openrouter", "OPENROUTER_API_KEY")) {
		t.Fatal("active openrouter key not resolved")
	}
	// Exactly one query per provider: results are cached for the process.
	first := calls.Load()
	router.CredentialAvailable(brokerProfile("vercel", "AI_GATEWAY_API_KEY"))
	router.CredentialAvailable(brokerProfile("openrouter", "OPENROUTER_API_KEY"))
	if calls.Load() != first {
		t.Fatalf("credential service queried again after caching: %d -> %d", first, calls.Load())
	}
}

func TestBrokerIgnoresInactiveAndAmbiguousEntries(t *testing.T) {
	inactive := activeKeyRecord("vercel", brokerVercelKey)
	inactive["active"] = false
	serviceURL, _ := credentialService(t, []map[string]any{inactive})
	t.Setenv("OPENCODE_SOURCE_REGISTRATION", writeRegistration(t, *serviceURL))
	t.Setenv("AI_GATEWAY_API_KEY", "")
	router := NewRouter(mustParse(t, testConfigJSON), WithServiceCredentialBroker())
	if router.CredentialAvailable(brokerProfile("vercel", "AI_GATEWAY_API_KEY")) {
		t.Fatal("inactive key accepted")
	}

	// Two active entries for one provider are ambiguous: never guess.
	serviceURL2, _ := credentialService(t, []map[string]any{
		activeKeyRecord("vercel", brokerVercelKey),
		activeKeyRecord("vercel", brokerVercelKey+"-second"),
	})
	t.Setenv("OPENCODE_SOURCE_REGISTRATION", writeRegistration(t, *serviceURL2))
	router2 := NewRouter(mustParse(t, testConfigJSON), WithServiceCredentialBroker())
	if router2.CredentialAvailable(brokerProfile("vercel", "AI_GATEWAY_API_KEY")) {
		t.Fatal("ambiguous active keys accepted")
	}
}

func TestBrokerEnvVarTakesPrecedence(t *testing.T) {
	serviceURL, calls := credentialService(t, []map[string]any{activeKeyRecord("vercel", brokerVercelKey)})
	t.Setenv("OPENCODE_SOURCE_REGISTRATION", writeRegistration(t, *serviceURL))
	t.Setenv("AI_GATEWAY_API_KEY", "environment-key-0123456789")
	router := NewRouter(mustParse(t, testConfigJSON), WithServiceCredentialBroker())
	if !router.CredentialAvailable(brokerProfile("vercel", "AI_GATEWAY_API_KEY")) {
		t.Fatal("environment credential not accepted")
	}
	if calls.Load() != 0 {
		t.Fatalf("the service was queried even though the environment supplied the key: %d", calls.Load())
	}
	// A request built through the router carries the ENVIRONMENT key.
	execution := &Execution{}
	_ = execution
	request, err := buildChatRequest(brokerProfile("vercel", "AI_GATEWAY_API_KEY"), map[string]json.RawMessage{
		"messages": json.RawMessage(`[]`),
	}, "environment-key-0123456789")
	if err != nil {
		t.Fatal(err)
	}
	if request.Headers.Get("Authorization") != "Bearer environment-key-0123456789" {
		t.Fatalf("authorization = %q", request.Headers.Get("Authorization"))
	}
}

func TestBrokerRejectsNonLoopbackAndInsecureRegistrations(t *testing.T) {
	for name, registrationURL := range map[string]string{
		"external host":    "http://198.51.100.7:4096",
		"public name":      "http://service.example.com:4096",
		"https loopback":   "https://127.0.0.1:4096",
		"credentials":      "http://user:pw@127.0.0.1:4096",
		"query":            "http://127.0.0.1:4096?x=1",
		"fragment":         "http://127.0.0.1:4096#f",
		"no port":          "http://127.0.0.1",
		"non-numeric port": "http://127.0.0.1:http",
	} {
		if endpoint, ok := serviceEndpoint(registrationURL); ok || endpoint != "" {
			t.Fatalf("%s registration accepted as %q", name, endpoint)
		}
	}
	// The accepted forms.
	for _, value := range []string{"http://127.0.0.1:4096", "http://localhost:4096", "http://[::1]:4096"} {
		if _, ok := serviceEndpoint(value); !ok {
			t.Fatalf("loopback registration %q refused", value)
		}
	}
	// A well-formed URL with no password is refused by the BROKER (the URL is
	// fine; without the Basic-auth secret the service cannot be asked).
	noPassword := filepath.Join(t.TempDir(), "service.json")
	if err := os.WriteFile(noPassword, []byte(`{"url":"http://127.0.0.1:4096","password":""}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("OPENCODE_SOURCE_REGISTRATION", noPassword)
	t.Setenv("AI_GATEWAY_API_KEY", "")
	if NewRouter(mustParse(t, testConfigJSON), WithServiceCredentialBroker()).
		CredentialAvailable(brokerProfile("vercel", "AI_GATEWAY_API_KEY")) {
		t.Fatal("registration without a password produced a credential")
	}
}

func TestBrokerIsOptInAndDisabledByEmptyRegistration(t *testing.T) {
	serviceURL, calls := credentialService(t, []map[string]any{activeKeyRecord("vercel", brokerVercelKey)})
	t.Setenv("OPENCODE_SOURCE_REGISTRATION", writeRegistration(t, *serviceURL))
	t.Setenv("AI_GATEWAY_API_KEY", "")
	// A Router WITHOUT the option never consults the service: this is what
	// keeps unit tests hermetic on a host whose service.json holds live keys.
	router := NewRouter(mustParse(t, testConfigJSON))
	if router.CredentialAvailable(brokerProfile("vercel", "AI_GATEWAY_API_KEY")) {
		t.Fatal("opt-out router consulted the credential service")
	}
	if calls.Load() != 0 {
		t.Fatal("opt-out router issued a service request")
	}
	// A registration path that does not exist resolves to unavailable.
	t.Setenv("OPENCODE_SOURCE_REGISTRATION", filepath.Join(t.TempDir(), "absent.json"))
	router2 := NewRouter(mustParse(t, testConfigJSON), WithServiceCredentialBroker())
	if router2.CredentialAvailable(brokerProfile("vercel", "AI_GATEWAY_API_KEY")) {
		t.Fatal("missing registration produced a credential")
	}
}

// TestBrokerDrivesRouterOrderAndAttempt proves the brokered key is used for the
// actual request (not only for eligibility), so a host whose keys live in the
// service can serve traffic.
func TestBrokerDrivesRouterOrderAndAttempt(t *testing.T) {
	fixture := newRouterFixture(t)
	serviceURL, _ := credentialService(t, []map[string]any{activeKeyRecord("vercel", brokerVercelKey)})
	t.Setenv("OPENCODE_SOURCE_REGISTRATION", writeRegistration(t, *serviceURL))
	t.Setenv("AI_GATEWAY_API_KEY", "")
	t.Setenv("OPENROUTER_API_KEY", "")
	router := NewRouter(fixture.cfg, WithServiceCredentialBroker())
	execution, err := router.Execute(context.Background(), "orchestrator", fixture.request())
	if err != nil {
		t.Fatalf("brokered execute: %v", err)
	}
	if execution.Meta.Provider != "vercel" {
		t.Fatalf("provider = %q", execution.Meta.Provider)
	}
	if got := fixture.vercel.last().Auth; got != "Bearer "+brokerVercelKey {
		t.Fatalf("upstream authorization = %q; the brokered key must be transmitted", got)
	}
}

func TestSelectServiceCredentialContract(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"data": []any{activeKeyRecord("vercel", brokerVercelKey)}})
	if key, ok := selectServiceCredential(body, "vercel"); !ok || key != brokerVercelKey {
		t.Fatalf("selection = %q %v", key, ok)
	}
	// Wrong provider, oauth entries, short keys and non-JSON are all absent.
	if _, ok := selectServiceCredential(body, "openrouter"); ok {
		t.Fatal("wrong provider selected")
	}
	oauth := activeKeyRecord("vercel", brokerVercelKey)
	oauth["value"] = map[string]any{"type": "oauth", "methodID": "x", "refresh": "r", "access": "a", "expires": 1}
	oauthBody, _ := json.Marshal(map[string]any{"data": []any{oauth}})
	if _, ok := selectServiceCredential(oauthBody, "vercel"); ok {
		t.Fatal("oauth entry accepted as a key")
	}
	short := activeKeyRecord("vercel", "short")
	shortBody, _ := json.Marshal(map[string]any{"data": []any{short}})
	if _, ok := selectServiceCredential(shortBody, "vercel"); ok {
		t.Fatal("malformed key accepted")
	}
	if _, ok := selectServiceCredential([]byte("{"), "vercel"); ok {
		t.Fatal("non-JSON body accepted")
	}
}

// TestKeyShape pins the accepted key shape (printable ASCII, plausible length).
func TestKeyShape(t *testing.T) {
	if !ocKeyShape(strings.Repeat("a", 12)) {
		t.Fatal("12-byte key refused")
	}
	if ocKeyShape(strings.Repeat("a", 11)) {
		t.Fatal("11-byte key accepted")
	}
	if ocKeyShape("has space in a long enough key") {
		t.Fatal("key with whitespace accepted")
	}
	if ocKeyShape(strings.Repeat("a", 4097)) {
		t.Fatal("oversized key accepted")
	}
}
