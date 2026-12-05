// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ayode-institute/blesbok/modelrouter"
)

const policyDocument = `{
  "providers": {
    "vercel": {"api": "chat-completions", "base_url": "BASEURL_VERCEL", "api_key_env": "AI_GATEWAY_API_KEY",
      "models": {"deepseek-flash-max": {"id": "deepseek/deepseek-v4.1-flash-1017", "context_window_tokens": 1048576, "parameters": {"reasoning": {"effort": "max"}}}}},
    "openrouter": {"api": "chat-completions", "base_url": "BASEURL_OPENROUTER", "api_key_env": "OPENROUTER_API_KEY",
      "models": {"deepseek-flash-max": {"id": "deepseek/deepseek-v4.1-flash-1017", "context_window_tokens": 1048576, "parameters": {"reasoning": {"effort": "max"}}}}}
  },
  "agents": {
    "router": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "deepseek-flash-max"}, {"provider": "openrouter", "model": "deepseek-flash-max"}]},
    "orchestrator": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "deepseek-flash-max"}, {"provider": "openrouter", "model": "deepseek-flash-max"}]},
    "planner": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "deepseek-flash-max"}]},
    "implementer": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "deepseek-flash-max"}]},
    "fixer": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "deepseek-flash-max"}]},
    "curator": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "deepseek-flash-max"}]},
    "plan-reviewer": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "deepseek-flash-max"}]},
    "change-reviewer": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "deepseek-flash-max"}]},
    "reviewer": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "deepseek-flash-max"}]}
  }
}`

// fixtureCatalog reads the committed provider catalog fixture, so these tests
// validate against the same metadata the package tests use.
func fixtureCatalog(t *testing.T, provider string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "modelrouter", "testdata", "catalogs", provider+".json"))
	if err != nil {
		t.Fatalf("fixture %s: %v", provider, err)
	}
	return data
}

// catalogHandler serves each provider's own catalog at its own path, because
// the two parsers are provider-specific by design.
func catalogHandler(t *testing.T, overrideVercel []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasPrefix(r.URL.Path, "/vercel"):
			if overrideVercel != nil {
				_, _ = w.Write(overrideVercel)
				return
			}
			_, _ = w.Write(fixtureCatalog(t, "vercel"))
		case strings.HasPrefix(r.URL.Path, "/openrouter"):
			_, _ = w.Write(fixtureCatalog(t, "openrouter"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}
}

// writePolicy starts a fake provider pair and writes a policy document
// pointing at it.
func writePolicy(t *testing.T) (string, *httptest.Server) {
	t.Helper()
	server := httptest.NewServer(catalogHandler(t, nil))
	t.Cleanup(server.Close)
	document := strings.ReplaceAll(policyDocument, "BASEURL_VERCEL", server.URL+"/vercel")
	document = strings.ReplaceAll(document, "BASEURL_OPENROUTER", server.URL+"/openrouter")
	path := filepath.Join(t.TempDir(), "agents.json")
	if err := os.WriteFile(path, []byte(document), 0o600); err != nil {
		t.Fatal(err)
	}
	return path, server
}

// neutralizeCICatalogMode makes the process look like a non-CI developer host.
// It clears EVERY marker inCI() honours (derived from ciMarkers, so it can never
// drift from the validator) plus the ambient offline mode, so a test asserting
// the non-CI path really exercises it.
func neutralizeCICatalogMode(t *testing.T) {
	t.Helper()
	for _, marker := range ciMarkers {
		t.Setenv(marker, "")
	}
	t.Setenv("MODEL_CATALOG_MODE", "")
}

func TestRunWritesLiveReportAndAcceptsAValidConfiguration(t *testing.T) {
	configPath, _ := writePolicy(t)
	reportPath := filepath.Join(t.TempDir(), "report.json")
	if err := run([]string{"-config", configPath, "-report", reportPath, "-timeout", "5s"}); err != nil {
		t.Fatalf("validate: %v", err)
	}
	data, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatalf("report: %v", err)
	}
	var report map[string]any
	if err := json.Unmarshal(data, &report); err != nil {
		t.Fatal(err)
	}
	if report["mode"] != "live" || len(report["config_sha256"].(string)) != 64 {
		t.Fatalf("report = %#v", report)
	}
	if providers, ok := report["providers"].([]any); !ok || len(providers) != 2 {
		t.Fatalf("providers = %#v", report["providers"])
	}
}

func TestRunRefusesUnsupportedEffortWithTheIssueDiagnostic(t *testing.T) {
	unsupported := []byte(`{"data":[{"id":"deepseek/deepseek-v4.1-flash-1017","type":"language","tags":["tool-use"],
      "supported_parameters":["tools"],"reasoning_options":[{"type":"effort","values":["low","high"]}]}]}`)
	server := httptest.NewServer(catalogHandler(t, unsupported))
	defer server.Close()
	document := strings.ReplaceAll(policyDocument, "BASEURL_VERCEL", server.URL+"/vercel")
	document = strings.ReplaceAll(document, "BASEURL_OPENROUTER", server.URL+"/openrouter")
	path := filepath.Join(t.TempDir(), "agents.json")
	if err := os.WriteFile(path, []byte(document), 0o600); err != nil {
		t.Fatal(err)
	}
	reportPath := filepath.Join(t.TempDir(), "report.json")
	// A STALE report from an earlier successful run must not survive a failed
	// validation: it would carry a matching digest and be launch-acceptable.
	if err := os.WriteFile(reportPath, []byte(`{"mode":"live","config_sha256":"stale"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	err := run([]string{"-config", path, "-report", reportPath, "-timeout", "5s"})
	if err == nil || !strings.Contains(err.Error(), "catalog compatibility failure") {
		t.Fatalf("error = %v", err)
	}
	// FAIL CLOSED: no report is published for a failed
	// run, and any stale report is removed.
	if _, statErr := os.Stat(reportPath); !os.IsNotExist(statErr) {
		data, _ := os.ReadFile(reportPath)
		t.Fatalf("a failed validation published a launch-acceptable report:\n%s", data)
	}
	// The JSON output still carries the diagnostics (a read-only channel).
	if err := run([]string{"-config", path, "-report", "", "-json", "-timeout", "5s"}); err == nil {
		t.Fatal("a failed validation returned nil")
	}
}

func TestOfflineModeIsRefusedInCIAndUsesTheSnapshotElsewhere(t *testing.T) {
	configPath, _ := writePolicy(t)
	t.Setenv("CI", "true")
	snapshotPath := filepath.Join(t.TempDir(), "snapshot.json")
	if err := run([]string{"-config", configPath, "-offline", "-snapshot", snapshotPath, "-report", ""}); err == nil ||
		!strings.Contains(err.Error(), "refused in CI") {
		t.Fatalf("offline in CI: %v", err)
	}
	neutralizeCICatalogMode(t)
	// Without a snapshot, offline validation fails closed naming the path.
	if err := run([]string{"-config", configPath, "-offline", "-snapshot", snapshotPath, "-report", ""}); err == nil ||
		!strings.Contains(err.Error(), snapshotPath) {
		t.Fatalf("missing snapshot: %v", err)
	}
	// A written snapshot then validates offline, and the report says so.
	if err := run([]string{"-config", configPath, "-report", "", "-write-snapshot", snapshotPath, "-timeout", "5s"}); err != nil {
		t.Fatalf("write snapshot: %v", err)
	}
	reportPath := filepath.Join(t.TempDir(), "report.json")
	if err := run([]string{"-config", configPath, "-offline", "-snapshot", snapshotPath, "-report", reportPath}); err != nil {
		t.Fatalf("offline validate: %v", err)
	}
	data, _ := os.ReadFile(reportPath)
	if !strings.Contains(string(data), `"mode": "offline"`) {
		t.Fatalf("offline report = %s", data)
	}
}

// TestOfflineValidationIsRefusedForEveryCICMarker is the regression test for the
// red CI gate: inCI() honours EVERY marker in ciMarkers, so a test
// that neutralizes only one of them asserts the wrong branch under GitHub
// Actions. Each marker is exercised alone, the exact dynamic rendering is
// asserted, the second entry into the same refusal (MODEL_CATALOG_MODE) is
// covered, and an all-cleared discriminator proves the refusal is not taken
// unconditionally. The configuration path is absent on purpose: the refusal
// precedes configuration resolution, so no test server — and no listener — is
// needed. Every run(...) passes -report "" so the real report is never deleted.
func TestOfflineValidationIsRefusedForEveryCICMarker(t *testing.T) {
	absentConfig := filepath.Join(t.TempDir(), "absent-agents.json")

	t.Run("every marker is honoured alone", func(t *testing.T) {
		for _, marker := range ciMarkers {
			t.Run(marker, func(t *testing.T) {
				neutralizeCICatalogMode(t)
				t.Setenv(marker, "true")
				err := run([]string{"-config", absentConfig, "-offline", "-report", ""})
				if err == nil || !strings.Contains(err.Error(), "refused in CI") {
					t.Fatalf("%s: offline in CI: %v", marker, err)
				}
				if !strings.Contains(err.Error(), marker+`="true"`) {
					t.Fatalf("%s: refusal did not name the marker: %v", marker, err)
				}
			})
		}
	})

	t.Run("the refusal renders every marker dynamically", func(t *testing.T) {
		neutralizeCICatalogMode(t)
		t.Setenv("CI", "")
		t.Setenv("GITHUB_ACTIONS", "true")
		err := run([]string{"-config", absentConfig, "-offline", "-report", ""})
		if err == nil {
			t.Fatal("offline in CI returned nil")
		}
		if !strings.Contains(err.Error(), `CI="" GITHUB_ACTIONS="true"`) {
			t.Fatalf("refusal evidence = %v", err)
		}
	})

	t.Run("MODEL_CATALOG_MODE offline enters the same refusal", func(t *testing.T) {
		neutralizeCICatalogMode(t)
		t.Setenv("MODEL_CATALOG_MODE", modelrouter.ModeOffline)
		t.Setenv("GITHUB_ACTIONS", "true")
		err := run([]string{"-config", absentConfig, "-report", ""})
		if err == nil || !strings.Contains(err.Error(), "refused in CI") {
			t.Fatalf("offline mode in CI: %v", err)
		}
		if !strings.Contains(err.Error(), `GITHUB_ACTIONS="true"`) {
			t.Fatalf("refusal did not name GITHUB_ACTIONS: %v", err)
		}
	})

	t.Run("all markers cleared proceeds to configuration resolution", func(t *testing.T) {
		neutralizeCICatalogMode(t)
		err := run([]string{"-config", absentConfig, "-offline", "-report", ""})
		if err == nil {
			t.Fatal("an absent configuration validated")
		}
		if strings.Contains(err.Error(), "refused in CI") {
			t.Fatalf("the refusal fired with every marker cleared: %v", err)
		}
		if !strings.Contains(err.Error(), absentConfig) {
			t.Fatalf("absent configuration error = %v", err)
		}
	})
}

// TestRunRefusesAnUndefinedProviderProfileReference is the hermetic negative
// control for the CI gate. An undefined profile or provider is
// refused by configuration validation, in memory, BEFORE any catalog fetch, so
// the control cannot pass for a network reason and needs no listener. Every
// subtest clears every CI marker and the ambient offline mode first, so run()
// can never short-circuit into the offline refusal before LoadFile. No -timeout
// is passed and no duration is gated: the refusal is synchronous.
func TestRunRefusesAnUndefinedProviderProfileReference(t *testing.T) {
	const (
		undefinedProfile  = "profile-that-does-not-exist"
		undefinedProvider = "provider-that-does-not-exist"
	)
	originalFixer := `"fixer": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "deepseek-flash-max"}]}`
	cases := []struct {
		name       string
		document   string
		diagnostic string
	}{
		{
			name: "undefined profile",
			document: strings.Replace(policyDocument, originalFixer,
				`"fixer": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "`+undefinedProfile+`"}]}`, 1),
			diagnostic: `profile "` + undefinedProfile + `" is not defined under provider "vercel"`,
		},
		{
			name: "undefined provider",
			document: strings.Replace(policyDocument, originalFixer,
				`"fixer": {"selection": "preferred", "choices": [{"provider": "`+undefinedProvider+`", "model": "deepseek-flash-max"}]}`, 1),
			diagnostic: `provider "` + undefinedProvider + `" is not configured`,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if testCase.document == policyDocument {
				t.Fatal("the negative-control mutation did not change the document")
			}
			neutralizeCICatalogMode(t)
			document := strings.ReplaceAll(testCase.document, "BASEURL_VERCEL", "http://127.0.0.1:1/vercel")
			document = strings.ReplaceAll(document, "BASEURL_OPENROUTER", "http://127.0.0.1:1/openrouter")
			configPath := filepath.Join(t.TempDir(), "agents.json")
			if err := os.WriteFile(configPath, []byte(document), 0o600); err != nil {
				t.Fatal(err)
			}
			written, err := os.ReadFile(configPath)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(written), undefinedProfile) && !strings.Contains(string(written), undefinedProvider) {
				t.Fatalf("mutation not applied:\n%s", written)
			}
			err = run([]string{"-config", configPath, "-report", ""})
			if err == nil {
				t.Fatal("an invalid configuration validated")
			}
			if !strings.Contains(err.Error(), testCase.diagnostic) {
				t.Fatalf("error = %v; want substring %q", err, testCase.diagnostic)
			}
		})
	}
}

func TestRunRemovesAPreExistingReportBeforeAFailingCatalogFetch(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	document := strings.ReplaceAll(policyDocument, "BASEURL_VERCEL", server.URL+"/vercel")
	document = strings.ReplaceAll(document, "BASEURL_OPENROUTER", server.URL+"/openrouter")
	configPath := filepath.Join(t.TempDir(), "agents.json")
	if err := os.WriteFile(configPath, []byte(document), 0o600); err != nil {
		t.Fatal(err)
	}
	reportPath := filepath.Join(t.TempDir(), "report.json")
	// A VALID report for these exact configuration bytes. Launchers bind to the
	// configuration digest, so leaving it behind after a fetch that never
	// completed would present stale catalog evidence as a fresh validation
	cfg, err := modelrouter.LoadFile(configPath)
	if err != nil {
		t.Fatal(err)
	}
	valid := modelrouter.BuildReport(cfg, nil, modelrouter.ModeLive, time.Now())
	valid.Providers = []modelrouter.ProviderReport{{
		Name: "vercel", Endpoint: "https://ai-gateway.vercel.sh/v1",
		FetchedAt: "2026-10-29T00:00:00Z", CatalogSHA256: strings.Repeat("a", 64),
	}}
	if err := valid.Write(reportPath); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"-config", configPath, "-report", reportPath, "-timeout", "2s"}); err == nil {
		t.Fatal("a failing catalog fetch returned nil")
	}
	if _, statErr := os.Stat(reportPath); !os.IsNotExist(statErr) {
		t.Fatalf("a pre-existing report survived a failed catalog fetch (stat err %v)", statErr)
	}
}

func TestConfigResolutionAndRoleValidation(t *testing.T) {
	configPath, server := writePolicy(t)
	if _, err := resolvePath(filepath.Join("does", "not", "exist.json")); err == nil {
		t.Fatal("absent configuration resolved")
	}
	if _, err := resolvePath(configPath); err != nil {
		t.Fatalf("absolute path: %v", err)
	}
	// Custom role names are accepted by the independent validator.
	document := strings.Replace(policyDocument, `"fixer"`, `"fixer-typo"`, 1)
	document = strings.ReplaceAll(document, "BASEURL_VERCEL", server.URL+"/vercel")
	document = strings.ReplaceAll(document, "BASEURL_OPENROUTER", server.URL+"/openrouter")
	path := filepath.Join(t.TempDir(), "agents.json")
	if err := os.WriteFile(path, []byte(document), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"-config", path, "-report", ""}); err != nil {
		t.Fatalf("role set: %v", err)
	}
}
