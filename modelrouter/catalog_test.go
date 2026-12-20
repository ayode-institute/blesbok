// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// mutateFixture edits the first entries of a provider fixture while preserving
// that fixture's envelope shape (Vercel carries an object header; OpenRouter
// does not).
func mutateFixture(t *testing.T, provider string, mutate func(entries []map[string]any)) []byte {
	t.Helper()
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(readFixture(t, provider+".json"), &envelope); err != nil {
		t.Fatal(err)
	}
	var entries []map[string]any
	if err := json.Unmarshal(envelope["data"], &entries); err != nil {
		t.Fatal(err)
	}
	mutate(entries)
	encoded, err := json.Marshal(entries)
	if err != nil {
		t.Fatal(err)
	}
	envelope["data"] = encoded
	body, err := json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "catalogs", name))
	if err != nil {
		t.Fatalf("fixture %s: %v", name, err)
	}
	return data
}

// catalogServer serves the two provider fixtures and records the authorization
// headers it received.
func catalogServer(t *testing.T) (*httptest.Server, *atomic.Int32, *sync.Map) {
	t.Helper()
	calls := &atomic.Int32{}
	auth := &sync.Map{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		for _, provider := range []string{"vercel", "openrouter"} {
			if strings.HasPrefix(r.URL.Path, "/"+provider) {
				auth.Store(provider, r.Header.Get("Authorization"))
			}
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasPrefix(r.URL.Path, "/vercel"):
			_, _ = w.Write(readFixture(t, "vercel.json"))
		case strings.HasPrefix(r.URL.Path, "/openrouter"):
			_, _ = w.Write(readFixture(t, "openrouter.json"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	return server, calls, auth
}

// fixtureConfig points both providers at a local server.
func fixtureConfig(t *testing.T, base string) *Config {
	t.Helper()
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", base+"/vercel", 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", base+"/openrouter", 1)
	return mustParse(t, doc)
}

func TestFetchCatalogsSendsBearerOnlyWhenConfigured(t *testing.T) {
	server, calls, auth := catalogServer(t)
	cfg := fixtureConfig(t, server.URL)
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-test-key")
	t.Setenv("OPENROUTER_API_KEY", "")

	catalogs, err := FetchCatalogs(context.Background(), cfg, DefaultFetchOptions())
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if calls.Load() != 2 {
		t.Fatalf("catalog calls = %d; each provider is fetched exactly once per run", calls.Load())
	}
	if value, _ := auth.Load("openrouter"); value != "" {
		t.Fatalf("an unauthenticated provider received an Authorization header: %q", value)
	}
	if value, _ := auth.Load("vercel"); value != "Bearer vercel-test-key" {
		t.Fatalf("keyed provider authorization = %q", value)
	}
	if catalogs["vercel"].Len() != 4 || catalogs["openrouter"].Len() != 4 {
		t.Fatalf("catalog sizes = %d/%d", catalogs["vercel"].Len(), catalogs["openrouter"].Len())
	}
	if len(catalogs["vercel"].BodySHA256) != 64 || catalogs["vercel"].FetchedAt.IsZero() {
		t.Fatalf("catalog provenance = %#v", catalogs["vercel"])
	}

	// With a key present the request carries it (last call wins in the recorder,
	// so fetch only the keyed provider here).
	t.Setenv("OPENROUTER_API_KEY", "openrouter-test-key")
	t.Setenv("AI_GATEWAY_API_KEY", "")
	if _, err := FetchCatalogs(context.Background(), cfg, DefaultFetchOptions()); err != nil {
		t.Fatalf("fetch keyed: %v", err)
	}
	if value, _ := auth.Load("openrouter"); value != "Bearer openrouter-test-key" {
		t.Fatalf("keyed fetch authorization = %q", value)
	}
	if value, _ := auth.Load("vercel"); value != "" {
		t.Fatalf("unkeyed provider received authorization %q", value)
	}
}

func TestFetchRetriesOnlyRetryableFailures(t *testing.T) {
	fixture := readFixture(t, "vercel.json")
	cases := []struct {
		name        string
		failures    int32
		status      int
		wantCalls   int32
		wantFailure string
	}{
		{"server error then success", 2, http.StatusInternalServerError, 3, ""},
		{"rate limit then success", 1, http.StatusTooManyRequests, 2, ""},
		{"unauthorized is terminal", 9, http.StatusUnauthorized, 1, "status 401"},
		{"bad request is terminal", 9, http.StatusBadRequest, 1, "status 400"},
		{"exhausted retries", 9, http.StatusInternalServerError, 3, "failed"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if calls.Add(1) <= testCase.failures {
					w.WriteHeader(testCase.status)
					return
				}
				_, _ = w.Write(fixture)
			}))
			defer server.Close()
			cfg := mustParse(t, strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", server.URL, 1))
			cfg.Providers = map[string]ProviderConfig{"vercel": cfg.Providers["vercel"]}
			for role, agent := range cfg.Agents {
				kept := agent.Choices[:0]
				for _, choice := range agent.Choices {
					if choice.Provider == "vercel" {
						kept = append(kept, choice)
					}
				}
				agent.Choices = kept
				cfg.Agents[role] = agent
			}
			options := DefaultFetchOptions()
			options.Backoff = [2]time.Duration{time.Millisecond, time.Millisecond}
			_, err := FetchCatalogs(context.Background(), cfg, options)
			if calls.Load() != testCase.wantCalls {
				t.Fatalf("attempts = %d; want %d", calls.Load(), testCase.wantCalls)
			}
			if testCase.wantFailure == "" {
				if err != nil {
					t.Fatalf("unexpected failure: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), testCase.wantFailure) {
				t.Fatalf("error = %v; want %q", err, testCase.wantFailure)
			}
		})
	}
}

// TestCatalogRequiredMetadataKeys proves the per-provider required-key contract
// for every key, enforced on the REFERENCED entry (the issue's rule) and
// reported through the same diagnostic a build failure prints.
func TestCatalogRequiredMetadataKeys(t *testing.T) {
	cfg := mustParse(t, testConfigJSON)
	for _, provider := range []string{"vercel", "openrouter"} {
		for _, key := range requiredCatalogKeys(provider) {
			if key == "id" {
				// An entry without an id cannot be indexed at all; the whole
				// catalog is unusable, which the envelope check refuses.
				t.Run(provider+"/id", func(t *testing.T) {
					mutated := mutateFixture(t, provider, func(entries []map[string]any) { delete(entries[0], "id") })
					if _, err := parseCatalog(provider, "endpoint", mutated, time.Now()); err == nil ||
						!strings.Contains(err.Error(), "carries no usable id") {
						t.Fatalf("id-less entry accepted: %v", err)
					}
				})
				continue
			}
			t.Run(provider+"/"+key, func(t *testing.T) {
				mutated := mutateFixture(t, provider, func(entries []map[string]any) {
					delete(entries[0], key)
				})
				catalog, err := parseCatalog(provider, "endpoint", mutated, time.Now())
				if err != nil {
					t.Fatalf("catalog envelope: %v", err)
				}
				catalogs := map[string]*ProviderCatalog{provider: catalog}
				diagnostics := ValidateCatalogs(cfg, catalogs, time.Now())
				joined := ""
				for _, diagnostic := range diagnostics {
					joined += diagnostic.String() + "\n"
				}
				if !strings.Contains(joined, "missing required catalog metadata key "+key) {
					t.Fatalf("missing %s was not reported:\n%s", key, joined)
				}
			})
		}
	}
	// An UNREFERENCED entry with an incomplete contract is not a failure: the
	// issue scopes required metadata to referenced entries, and blocking a
	// configuration for a model it never names would be a false negative.
	t.Run("unreferenced entry tolerated", func(t *testing.T) {
		mutated := mutateFixture(t, "vercel", func(entries []map[string]any) {
			delete(entries[2], "reasoning_options")
		})
		catalog, err := parseCatalog("vercel", "endpoint", mutated, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		for _, diagnostic := range ValidateCatalogs(cfg, map[string]*ProviderCatalog{"vercel": catalog}, time.Now()) {
			// The openrouter provider is deliberately absent from this map, so
			// only its own "catalog was not fetched" diagnostic is legitimate.
			if diagnostic.Provider != "openrouter" {
				t.Fatalf("unreferenced entry caused a failure: %s", diagnostic)
			}
		}
	})
}

func TestValidateCatalogsExampleDocumentPasses(t *testing.T) {
	cfg, err := LoadFile(filepath.Join("..", "examples", "agents.json"))
	if err != nil {
		t.Fatal(err)
	}
	catalogs := map[string]*ProviderCatalog{}
	for _, provider := range []string{"vercel", "openrouter"} {
		catalog, err := parseCatalog(provider, catalogEndpoint(provider), readFixture(t, provider+".json"), time.Date(2026, 10, 28, 12, 0, 0, 0, time.UTC))
		if err != nil {
			t.Fatalf("%s fixture: %v", provider, err)
		}
		catalogs[provider] = catalog
	}
	if diagnostics := ValidateCatalogs(cfg, catalogs, time.Date(2026, 10, 28, 12, 0, 0, 0, time.UTC)); len(diagnostics) != 0 {
		for _, diagnostic := range diagnostics {
			t.Errorf("unexpected diagnostic:\n%s", diagnostic)
		}
	}
}

// TestValidateCatalogsDiagnosticShape pins the exact multi-line diagnostic the
// issue asks for: agent, choice index, provider, profile, model, the problem,
// and the allowed values.
func TestValidateCatalogsDiagnosticShape(t *testing.T) {
	doc := `{
      "providers": {
        "vercel": {"api": "chat-completions", "base_url": "https://ai-gateway.vercel.sh/v1", "api_key_env": "AI_GATEWAY_API_KEY",
          "models": {"gemini-argon-max": {"id": "google/gemini-4-argon", "context_window_tokens": 1000000, "parameters": {"reasoning": {"effort": "max"}}}}},
        "openrouter": {"api": "chat-completions", "base_url": "https://openrouter.ai/api/v1", "api_key_env": "OPENROUTER_API_KEY",
          "models": {"gemini-argon-max": {"id": "google/gemini-4-argon", "context_window_tokens": 1048576, "parameters": {"reasoning": {"effort": "max"}}}}}
      },
      "agents": {"orchestrator": {"selection": "preferred", "choices": [
        {"provider": "vercel", "model": "gemini-argon-max"},
        {"provider": "openrouter", "model": "gemini-argon-max"}]}}
    }`
	cfg := mustParse(t, doc)
	catalogs := map[string]*ProviderCatalog{}
	for _, provider := range []string{"vercel", "openrouter"} {
		catalog, err := parseCatalog(provider, catalogEndpoint(provider), readFixture(t, provider+".json"), time.Now())
		if err != nil {
			t.Fatal(err)
		}
		catalogs[provider] = catalog
	}
	diagnostics := ValidateCatalogs(cfg, catalogs, time.Date(2026, 10, 28, 12, 0, 0, 0, time.UTC))
	if len(diagnostics) != 2 {
		t.Fatalf("diagnostics = %d: %#v", len(diagnostics), diagnostics)
	}
	want := "agents.orchestrator.choices[1]: provider=openrouter profile=gemini-argon-max\n" +
		"model=google/gemini-4-argon: reasoning.effort=\"max\" is unsupported\n" +
		"allowed values: low, medium, high"
	if diagnostics[1].String() != want {
		t.Fatalf("diagnostic =\n%s\nwant:\n%s", diagnostics[1].String(), want)
	}
	if diagnostics[0].ChoiceIndex != 0 || !strings.Contains(diagnostics[0].String(), "is unsupported") {
		t.Fatalf("vercel diagnostic = %s", diagnostics[0].String())
	}
}

func TestCapabilityAndDeprecationRules(t *testing.T) {
	now := time.Date(2026, 10, 28, 12, 0, 0, 0, time.UTC)
	vercelDoc := func(mutate func(entry map[string]any)) *ProviderCatalog {
		body := mutateFixture(t, "vercel", func(entries []map[string]any) { mutate(entries[0]) })
		catalog, err := parseCatalog("vercel", "e", body, now)
		if err != nil {
			t.Fatal(err)
		}
		return catalog
	}
	openrouterDoc := func(mutate func(entry map[string]any)) *ProviderCatalog {
		body := mutateFixture(t, "openrouter", func(entries []map[string]any) { mutate(entries[0]) })
		catalog, err := parseCatalog("openrouter", "e", body, now)
		if err != nil {
			t.Fatal(err)
		}
		return catalog
	}
	profile := ResolvedProfile{
		Provider: "vercel", Profile: "deepseek-flash-max", ModelID: "deepseek/deepseek-v4.1-flash-1017",
		ContextWindowTokens: 1048576,
		Parameters:          map[string]any{"reasoning": map[string]any{"effort": "max"}},
	}
	openrouterProfile := ResolvedProfile{
		Provider: "openrouter", Profile: "deepseek-flash-max", ModelID: "deepseek/deepseek-v4.1-flash-1017",
		ContextWindowTokens: 1048576,
		Parameters:          map[string]any{"reasoning": map[string]any{"effort": "max"}},
	}
	cases := []struct {
		name    string
		catalog *ProviderCatalog
		profile ResolvedProfile
		want    string
	}{
		{"vercel wrong type", vercelDoc(func(e map[string]any) { e["type"] = "embedding" }), profile, `model type is "embedding"`},
		{"vercel no tools", vercelDoc(func(e map[string]any) { e["supported_parameters"] = []any{"temperature"} }), profile, "does not include \"tools\""},
		{"vercel no tool-use tag", vercelDoc(func(e map[string]any) { e["tags"] = []any{"reasoning"} }), profile, "does not include \"tool-use\""},
		{"vercel retired", vercelDoc(func(e map[string]any) { e["deprecated_at"] = "2026-01-01" }), profile, "retired or retiring"},
		{"vercel unparseable deprecation", vercelDoc(func(e map[string]any) { e["deprecated_at"] = "soon" }), profile, "not a parseable"},
		{"openrouter no text", openrouterDoc(func(e map[string]any) {
			e["architecture"] = map[string]any{"output_modalities": []any{"image"}}
		}), openrouterProfile, "does not include \"text\""},
		{"openrouter expired", openrouterDoc(func(e map[string]any) { e["expiration_date"] = "2026-02-02T00:00:00Z" }), openrouterProfile, "retired or retiring"},
		{"openrouter bad expiration", openrouterDoc(func(e map[string]any) { e["expiration_date"] = "never" }), openrouterProfile, "not a parseable"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			problems := entryProblems(testCase.catalog.entries[testCase.profile.ModelID], testCase.profile, now)
			joined := strings.Join(problems, "\n")
			if !strings.Contains(joined, testCase.want) {
				t.Fatalf("problems = %q; want %q", joined, testCase.want)
			}
		})
	}
	// A future deprecation is still active.
	future := vercelDoc(func(e map[string]any) { e["deprecated_at"] = "2027-01-01T00:00:00Z" })
	if problems := entryProblems(future.entries[profile.ModelID], profile, now); len(problems) != 0 {
		t.Fatalf("future deprecation treated as retired: %v", problems)
	}
	// An absent deprecated_at is the documented Vercel active form.
	active := vercelDoc(func(e map[string]any) { delete(e, "deprecated_at") })
	if problems := entryProblems(active.entries[profile.ModelID], profile, now); len(problems) != 0 {
		t.Fatalf("absent deprecated_at refused: %v", problems)
	}
}

// TestContextWindowDeclarationIsCrossChecked pins 's build-time
// half: where a provider catalog advertises a context window, a profile's
// declared value must equal it, and a mismatch is a named diagnostic rather
// than a silently different guard budget.
func TestContextWindowDeclarationIsCrossChecked(t *testing.T) {
	now := time.Date(2026, 10, 28, 12, 0, 0, 0, time.UTC)
	doc := `{
      "providers": {
        "vercel": {"api": "chat-completions", "base_url": "https://ai-gateway.vercel.sh/v1", "api_key_env": "AI_GATEWAY_API_KEY",
          "models": {"gemini-argon-max": {"id": "google/gemini-4-argon", "context_window_tokens": 1000000}}}
      },
      "agents": {"orchestrator": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "gemini-argon-max"}]}}
    }`
	cfg := mustParse(t, doc)
	catalog, err := parseCatalog("vercel", catalogEndpoint("vercel"), readFixture(t, "vercel.json"), now)
	if err != nil {
		t.Fatal(err)
	}
	catalogs := map[string]*ProviderCatalog{"vercel": catalog}
	if diagnostics := ValidateCatalogs(cfg, catalogs, now); len(diagnostics) != 0 {
		t.Fatalf("matching declaration produced diagnostics: %v", diagnostics)
	}

	mismatch := mustParse(t, strings.Replace(doc, `"context_window_tokens": 1000000`, `"context_window_tokens": 1048576`, 1))
	diagnostics := ValidateCatalogs(mismatch, catalogs, now)
	if len(diagnostics) != 1 || !strings.Contains(diagnostics[0].String(), "context_window_tokens=1048576 does not match the catalog's context_window=1000000") {
		t.Fatalf("mismatched declaration diagnostics = %v", diagnostics)
	}
}

// TestBuildReportRecordsContextWindowProvenance pins the other half of D3: a
// report states the declared window on every model row and says whether the
// catalog corroborated it ("catalog") or advertised none this gateway reads
// ("declared_only"). A declaration is never silently presented as verified.
func TestBuildReportRecordsContextWindowProvenance(t *testing.T) {
	now := time.Date(2026, 10, 28, 12, 0, 0, 0, time.UTC)
	cfg, err := LoadFile(filepath.Join("..", "examples", "agents.json"))
	if err != nil {
		t.Fatalf("load example agents.json: %v", err)
	}
	catalogs := map[string]*ProviderCatalog{}
	for _, provider := range []string{"vercel", "openrouter"} {
		catalog, err := parseCatalog(provider, catalogEndpoint(provider), readFixture(t, provider+".json"), now)
		if err != nil {
			t.Fatal(err)
		}
		catalogs[provider] = catalog
	}
	report := BuildReport(cfg, catalogs, ModeLive, now)
	if len(report.Models) == 0 {
		t.Fatal("report carries no models")
	}
	for _, model := range report.Models {
		if model.ContextWindowTokens <= 0 {
			t.Fatalf("%s/%s declares no context window on its report row", model.Provider, model.Profile)
		}
		if model.ContextWindowSource != ContextWindowSourceCatalog {
			t.Fatalf("%s/%s context-window source = %q; both captured catalogs advertise one", model.Provider, model.Profile, model.ContextWindowSource)
		}
	}

	// A captured catalog that advertises NO window must record the declaration
	// as "declared only" rather than silently presenting it as verified.
	stripped, err := parseCatalog("openrouter", catalogEndpoint("openrouter"), mutateFixture(t, "openrouter", func(entries []map[string]any) {
		for _, entry := range entries {
			delete(entry, "context_length")
		}
	}), now)
	if err != nil {
		t.Fatal(err)
	}
	catalogs["openrouter"] = stripped
	report = BuildReport(cfg, catalogs, ModeLive, now)
	for _, model := range report.Models {
		if model.Provider != "openrouter" {
			continue
		}
		if model.ContextWindowSource != ContextWindowSourceDeclaredOnly {
			t.Fatalf("%s/%s context-window source = %q; a catalog with no window must record declared_only", model.Provider, model.Profile, model.ContextWindowSource)
		}
		if model.ContextWindowTokens <= 0 {
			t.Fatalf("%s/%s lost its declared window", model.Provider, model.Profile)
		}
	}
}

func TestSnapshotRoundTripPreservesValidation(t *testing.T) {
	now := time.Date(2026, 10, 28, 12, 0, 0, 0, time.UTC)
	catalogs := map[string]*ProviderCatalog{}
	for _, provider := range []string{"vercel", "openrouter"} {
		catalog, err := parseCatalog(provider, catalogEndpoint(provider), readFixture(t, provider+".json"), now)
		if err != nil {
			t.Fatal(err)
		}
		catalogs[provider] = catalog
	}
	path := filepath.Join(t.TempDir(), "catalog-snapshot.json")
	if err := WriteSnapshot(path, catalogs, now); err != nil {
		t.Fatalf("write snapshot: %v", err)
	}
	reloaded, err := LoadSnapshot(path)
	if err != nil {
		t.Fatalf("load snapshot: %v", err)
	}
	if reloaded["vercel"].Len() != 4 || reloaded["openrouter"].BodySHA256 != catalogs["openrouter"].BodySHA256 {
		t.Fatalf("snapshot lost entries or provenance")
	}
	cfg, err := LoadFile(filepath.Join("..", "examples", "agents.json"))
	if err != nil {
		t.Fatal(err)
	}
	if diagnostics := ValidateCatalogs(cfg, reloaded, now); len(diagnostics) != 0 {
		t.Fatalf("offline validation disagrees with live: %#v", diagnostics)
	}
	// A snapshot whose entry key disagrees with its id is refused.
	var snapshot Snapshot
	data, _ := os.ReadFile(path)
	if err := json.Unmarshal(data, &snapshot); err != nil {
		t.Fatal(err)
	}
	vercel := snapshot.Providers["vercel"]
	vercel.Models["mismatched"] = vercel.Models["deepseek/deepseek-v4.1-flash-1017"]
	snapshot.Providers["vercel"] = vercel
	mutated, _ := json.Marshal(snapshot)
	badPath := filepath.Join(t.TempDir(), "bad-snapshot.json")
	if err := os.WriteFile(badPath, mutated, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadSnapshot(badPath); err == nil || !strings.Contains(err.Error(), "does not match its id") {
		t.Fatalf("mismatched snapshot key accepted: %v", err)
	}
}

func TestValidationReportWriteAndVerify(t *testing.T) {
	cfg := mustParse(t, testConfigJSON)
	now := time.Date(2026, 10, 28, 12, 0, 0, 0, time.UTC)
	catalogs := map[string]*ProviderCatalog{}
	for _, provider := range []string{"vercel", "openrouter"} {
		catalog, err := parseCatalog(provider, catalogEndpoint(provider), readFixture(t, provider+".json"), now)
		if err != nil {
			t.Fatal(err)
		}
		catalogs[provider] = catalog
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "model-validation-report.json")
	report := BuildReport(cfg, catalogs, ModeLive, now)
	if err := report.Write(path); err != nil {
		t.Fatalf("write report: %v", err)
	}
	// Structure: mode, config digest, per-model rows, per-provider provenance.
	data, _ := os.ReadFile(path)
	for _, want := range []string{`"mode": "live"`, `"config_sha256"`, `"validated_at"`, `"models"`, `"diagnostics"`, `"providers"`, `"fetched_at"`, `"catalog_sha256"`} {
		if !strings.Contains(string(data), want) {
			t.Fatalf("report missing %s:\n%s", want, data)
		}
	}
	if err := VerifyReport(path, cfg.Digest()); err != nil {
		t.Fatalf("live matching report refused: %v", err)
	}
	if err := VerifyReport(path, strings.Repeat("0", 64)); err == nil || !strings.Contains(err.Error(), "stale") {
		t.Fatalf("stale report accepted: %v", err)
	}
	offline := BuildReport(cfg, catalogs, ModeOffline, now)
	if err := offline.Write(path); err != nil {
		t.Fatal(err)
	}
	if err := VerifyReport(path, cfg.Digest()); err == nil || !strings.Contains(err.Error(), `"offline" mode`) {
		t.Fatalf("offline report accepted at launch: %v", err)
	}
	if err := VerifyReport(filepath.Join(dir, "absent.json"), cfg.Digest()); err == nil || !strings.Contains(err.Error(), "missing or unreadable") {
		t.Fatalf("absent report accepted: %v", err)
	}
	if err := os.WriteFile(path, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := VerifyReport(path, cfg.Digest()); err == nil || !strings.Contains(err.Error(), "not valid JSON") {
		t.Fatalf("malformed report accepted: %v", err)
	}
}

// TestVerifyReportRefusesFailedOrIncompleteValidation is the earlier R1 HIGH 2
// gate: a live report whose digest matches is NOT sufficient evidence that the
// validation succeeded. Every shape below must be refused at launch.
func TestVerifyReportRefusesFailedOrIncompleteValidation(t *testing.T) {
	cfg := mustParse(t, testConfigJSON)
	digest := cfg.Digest()
	dir := t.TempDir()
	model := `{"agent":"orchestrator","provider":"vercel","profile":"p","model":"m"}`
	provider := `{"name":"vercel","endpoint":"e","fetched_at":"f","catalog_sha256":"c"}`
	cases := []struct {
		name   string
		report string
		want   string
	}{
		{
			name:   "non-empty diagnostics",
			report: `{"mode":"live","config_sha256":"` + digest + `","models":[` + model + `],"diagnostics":["reasoning.effort=\"max\" is unsupported"],"providers":[` + provider + `]}`,
			want:   "1 diagnostic failure(s)",
		},
		{
			name:   "diagnostics field absent",
			report: `{"mode":"live","config_sha256":"` + digest + `","models":[` + model + `],"providers":[` + provider + `]}`,
			want:   "records no diagnostics field",
		},
		{
			name:   "diagnostics null",
			report: `{"mode":"live","config_sha256":"` + digest + `","models":[` + model + `],"diagnostics":null,"providers":[` + provider + `]}`,
			want:   "records no diagnostics field",
		},
		{
			name:   "no models",
			report: `{"mode":"live","config_sha256":"` + digest + `","models":[],"diagnostics":[],"providers":[` + provider + `]}`,
			want:   "incomplete (models=0 providers=1)",
		},
		{
			name:   "no providers",
			report: `{"mode":"live","config_sha256":"` + digest + `","models":[` + model + `],"diagnostics":[],"providers":[]}`,
			want:   "incomplete (models=1 providers=0)",
		},
	}
	for _, testCase := range cases {
		path := filepath.Join(dir, strings.ReplaceAll(testCase.name, " ", "-")+".json")
		if err := os.WriteFile(path, []byte(testCase.report), 0o600); err != nil {
			t.Fatal(err)
		}
		err := VerifyReport(path, digest)
		if err == nil {
			t.Fatalf("%s: a launch-acceptable report was accepted", testCase.name)
		}
		if !strings.Contains(err.Error(), testCase.want) {
			t.Fatalf("%s: error %q does not name %q", testCase.name, err, testCase.want)
		}
	}
	// The positive control: the same document shape WITH an empty diagnostics
	// array and non-empty models/providers is accepted.
	path := filepath.Join(dir, "clean.json")
	if err := os.WriteFile(path, []byte(`{"mode":"live","config_sha256":"`+digest+`","models":[`+model+`],"diagnostics":[],"providers":[`+provider+`]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := VerifyReport(path, digest); err != nil {
		t.Fatalf("clean report refused: %v", err)
	}
}

func TestValidationReportCreatesParentDirectory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "build", "report.json")
	report := ValidationReport{}
	if err := report.Write(path); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
}
