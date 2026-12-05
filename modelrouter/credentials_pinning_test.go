// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRegistrationPathStateSemantics(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("OPENCODE_SOURCE_REGISTRATION", "")
	t.Setenv("XDG_STATE_HOME", "relative-state")
	if path, err := registrationPath(); err == nil || !strings.Contains(err.Error(), "XDG_STATE_HOME must be an absolute path") {
		t.Fatalf("relative state: got path=%q err=%v", path, err)
	}
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	explicit := filepath.Join(t.TempDir(), "source.json")
	t.Setenv("OPENCODE_SOURCE_REGISTRATION", explicit)
	if path, err := registrationPath(); err != nil || path != explicit {
		t.Fatalf("explicit registration precedence: got path=%q err=%v", path, err)
	}
}

func TestRegistrationPathPinnedStateWithHomeUnset(t *testing.T) {
	t.Setenv("HOME", "placeholder")
	if err := os.Unsetenv("HOME"); err != nil {
		t.Fatal(err)
	}
	t.Setenv("OPENCODE_SOURCE_REGISTRATION", "")
	state := t.TempDir()
	t.Setenv("XDG_STATE_HOME", state)
	path, err := registrationPath()
	want := filepath.Join(state, "opencode", "service.json")
	if err != nil || path != want {
		t.Fatalf("pinned state root is unusable with HOME unset: path=%q want=%q err=%v", path, want, err)
	}
}

func TestGatewayBrokerPinnedStateWithHomeUnset(t *testing.T) {
	serviceURL, calls := credentialService(t, []map[string]any{activeKeyRecord("vercel", brokerVercelKey)})
	registration := writeRegistration(t, *serviceURL)
	contents, err := os.ReadFile(registration)
	if err != nil {
		t.Fatal(err)
	}
	passwdHome := t.TempDir()
	state := filepath.Join(passwdHome, ".local", "state")
	path := filepath.Join(state, "opencode", "service.json")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, contents, 0o600); err != nil {
		t.Fatal(err)
	}
	// The standalone broker uses the explicitly pinned XDG state directory.
	t.Setenv("HOME", "placeholder")
	if err := os.Unsetenv("HOME"); err != nil {
		t.Fatal(err)
	}
	t.Setenv("OPENCODE_SOURCE_REGISTRATION", "")
	t.Setenv("XDG_STATE_HOME", state)
	t.Setenv("AI_GATEWAY_API_KEY", "")
	router := NewRouter(mustParse(t, testConfigJSON), WithServiceCredentialBroker())
	if !router.CredentialAvailable(brokerProfile("vercel", "AI_GATEWAY_API_KEY")) || calls.Load() != 1 {
		t.Fatalf("gateway could not obtain the fake active key from the pinned state root with HOME unset; service queries=%d", calls.Load())
	}
}

func TestRegistrationPathFallbackRequiresHome(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("OPENCODE_SOURCE_REGISTRATION", "")
	t.Setenv("XDG_STATE_HOME", "")
	want := filepath.Join(home, ".local", "state", "opencode", "service.json")
	if path, err := registrationPath(); err != nil || path != want {
		t.Fatalf("HOME fallback: got path=%q err=%v, want %q", path, err, want)
	}
	if err := os.Unsetenv("HOME"); err != nil {
		t.Fatal(err)
	}
	if path, err := registrationPath(); err == nil || path != "" {
		t.Fatalf("neither root available: got path=%q err=%v", path, err)
	}
}
