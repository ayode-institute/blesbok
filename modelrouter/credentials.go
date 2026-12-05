// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Provider keys can be resolved from an optional OpenCode background service
// credential store when they are not exported into the environment. It uses a
// loopback API with the service's own Basic-auth password:
//
//	${XDG_STATE_HOME:-$HOME/.local/state}/opencode/service.json
//	  {"id":…,"version":…,"url":"http://127.0.0.1:<port>","pid":…,"password":…}
//	GET <url>/api/credential (Authorization: Basic base64("opencode:<password>"))
//	  {"data":[{"id":…,"integrationID":"vercel","active":true,
//	            "value":{"type":"key","key":"…"}}, …]}
//
// The broker is deliberately OPT-IN (`WithServiceCredentialBroker`): a Router
// built without it consults the environment only. That keeps every unit test
// hermetic on a host that happens to have a live service.json, while the two
// production entry points (`cmd/blesbok` serve/resolve modes) enable it.

// serviceRegistration is the bounded projection of the service document.
type serviceRegistration struct {
	URL      string `json:"url"`
	Password string `json:"password"`
}

// credentialBroker resolves a provider key from the environment first and then
// (when enabled) from the local OpenCode service. Resolved keys are cached in
// memory per provider for the life of the process; nothing is written to disk.
type credentialBroker struct {
	observe func(string, any)
	enabled bool
	client  *http.Client

	mu    sync.Mutex
	cache map[string]string
}

const (
	serviceCredentialBodyLimit = 1 << 18
	serviceRegistrationLimit   = 16 << 10
	serviceQueryTimeout        = 3 * time.Second
)

func newCredentialBroker(enabled bool) *credentialBroker {
	return &credentialBroker{
		enabled: enabled,
		cache:   map[string]string{},
		client: &http.Client{
			Transport: &http.Transport{
				Proxy:                  nil,
				DisableCompression:     true,
				DialContext:            (&net.Dialer{Timeout: 3 * time.Second}).DialContext,
				MaxResponseHeaderBytes: 16 << 10,
			},
			// A redirect would move the credential request off the loopback
			// endpoint the registration proved.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

// resolve returns the key for one profile. The environment ALWAYS wins, so an
// operator's explicit export is never overridden by a stale service entry.
func (b *credentialBroker) resolve(profile ResolvedProfile) (string, bool) {
	if key := strings.TrimSpace(os.Getenv(profile.APIKeyEnv)); key != "" {
		if b != nil && b.observe != nil {
			b.observe("credentials", map[string]any{"provider": profile.Provider, "source": "environment", "available": true})
		}
		return key, true
	}
	if b == nil || !b.enabled {
		return "", false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if key, present := b.cache[profile.Provider]; present {
		if b.observe != nil {
			b.observe("credentials", map[string]any{"provider": profile.Provider, "source": "cache", "available": true})
		}
		return key, true
	}
	key, ok := b.fetch(profile.Provider)
	if b.observe != nil {
		b.observe("credentials", map[string]any{"provider": profile.Provider, "source": "broker", "available": ok})
	}
	if !ok {
		return "", false
	}
	b.cache[profile.Provider] = key
	return key, true
}

// forget drops a cached provider key (used when a provider reports an auth
// failure, so the next invocation re-reads a rotated credential).
func (b *credentialBroker) forget(provider string) {
	if b == nil || !b.enabled {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.cache, provider)
	if b.observe != nil {
		b.observe("credentials", map[string]any{"provider": provider, "kind": "cache_invalidated"})
	}
}

// registrationPath is the service document location. OPENCODE_SOURCE_REGISTRATION
// names it explicitly (the coordinator's own seam); otherwise the XDG state
// directory is used, falling back to HOME only when the state root is absent.
func registrationPath() (string, error) {
	if explicit := strings.TrimSpace(os.Getenv("OPENCODE_SOURCE_REGISTRATION")); explicit != "" {
		if !filepath.IsAbs(explicit) {
			return "", refuse("OPENCODE_SOURCE_REGISTRATION must be an absolute path")
		}
		return filepath.Clean(explicit), nil
	}
	state := strings.TrimSpace(os.Getenv("XDG_STATE_HOME"))
	if state == "" {
		// A pinned state root is sufficient even when the launcher has no HOME.
		home, err := os.UserHomeDir()
		if err != nil {
			return "", refuse("cannot resolve the home directory for the OpenCode service registration")
		}
		state = filepath.Join(home, ".local", "state")
	}
	if !filepath.IsAbs(state) {
		return "", refuse("XDG_STATE_HOME must be an absolute path")
	}
	return filepath.Join(state, "opencode", "service.json"), nil
}

// fetch reads the registration and asks the service for the provider's active
// key. Every doubt (missing/oversized file, non-loopback URL, non-2xx, no
// single active key) resolves to "not available" — never to a guess.
func (b *credentialBroker) fetch(provider string) (string, bool) {
	path, err := registrationPath()
	if err != nil {
		return "", false
	}
	data, err := os.ReadFile(path)
	if err != nil || len(data) > serviceRegistrationLimit {
		return "", false
	}
	var registration serviceRegistration
	if err := json.Unmarshal(data, &registration); err != nil {
		return "", false
	}
	endpoint, ok := serviceEndpoint(registration.URL)
	if !ok || strings.TrimSpace(registration.Password) == "" {
		return "", false
	}
	key, ok := b.queryCredential(endpoint, registration.Password, provider)
	return key, ok
}

// serviceEndpoint validates the registration URL: loopback HTTP, no
// credentials, query or fragment, explicit port.
func serviceEndpoint(raw string) (string, bool) {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || parsed.Scheme != "http" || parsed.Host == "" {
		return "", false
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return "", false
	}
	hostIP := net.ParseIP(parsed.Hostname())
	if !strings.EqualFold(parsed.Hostname(), "localhost") && (hostIP == nil || !hostIP.IsLoopback()) {
		return "", false
	}
	if _, err := portNumber(parsed.Port()); err != nil {
		return "", false
	}
	return parsed.Scheme + "://" + parsed.Host, true
}

func portNumber(port string) (int, error) {
	if port == "" {
		return 0, refuse("missing port")
	}
	value := 0
	for _, character := range port {
		if character < '0' || character > '9' {
			return 0, refuse("non-numeric port")
		}
		value = value*10 + int(character-'0')
	}
	if value < 1 || value > 65535 {
		return 0, refuse("port out of range")
	}
	return value, nil
}

// queryCredential performs the bounded authenticated read.
func (b *credentialBroker) queryCredential(endpoint, password, provider string) (string, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), serviceQueryTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/api/credential", nil)
	if err != nil {
		return "", false
	}
	request.SetBasicAuth("opencode", password)
	request.Header.Set("Accept", "application/json")
	response, err := b.client.Do(request)
	if err != nil {
		return "", false
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, serviceCredentialBodyLimit+1))
	if err != nil || len(body) > serviceCredentialBodyLimit {
		return "", false
	}
	if response.StatusCode < 200 || response.StatusCode > 299 {
		return "", false
	}
	return selectServiceCredential(body, provider)
}

// selectServiceCredential picks the single ACTIVE `key` entry for the provider.
// An ambiguous (two active) or absent entry is not a credential: the caller
// must not guess which key to bill.
func selectServiceCredential(body []byte, provider string) (string, bool) {
	var envelope struct {
		Data []struct {
			IntegrationID string `json:"integrationID"`
			Active        bool   `json:"active"`
			Value         struct {
				Type string `json:"type"`
				Key  string `json:"key"`
			} `json:"value"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return "", false
	}
	selected := ""
	matches := 0
	for _, entry := range envelope.Data {
		if entry.IntegrationID != provider || !entry.Active {
			continue
		}
		if entry.Value.Type != "key" {
			return "", false
		}
		matches++
		selected = entry.Value.Key
	}
	if matches != 1 || !ocKeyShape(selected) {
		return "", false
	}
	return selected, true
}

// ocKeyShape mirrors the coordinator's accepted key shape: printable ASCII of
// a plausible length. It rejects an empty or whitespace-bearing value before
// it can be placed in an Authorization header.
func ocKeyShape(key string) bool {
	if len(key) < 12 || len(key) > 4096 {
		return false
	}
	for _, character := range key {
		if character < 33 || character > 126 {
			return false
		}
	}
	return true
}
