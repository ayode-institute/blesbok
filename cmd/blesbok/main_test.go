// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ayode-institute/blesbok/durableroot"
	"github.com/ayode-institute/blesbok/modelrouter"
)

// durableTempDir returns a temp directory that SATISFIES durableroot's
// durability rule. t.TempDir() lands under $TMPDIR, which on a tmpfs host is
// exactly what the rule refuses, so when that happens the helper
// falls back to a directory under the durable root itself and removes it at
// cleanup. A test that exercises the durable default must never assert against
// a path the production rule would reject.
//
// THE RETURNED FIXTURE IS VERIFIED, NOT ASSUMED. It is put through the SAME
// durableroot.Validate the gateway calls, and a refusal FAILS the test instead
// of silently leaving a volatile path in place. That gate is not decoration: on
// a host whose $TMPDIR is disk-backed every `t.TempDir()` fixture happens to
// satisfy the rule, so a tmpfs-only defect cannot be seen there at all. It was
// seen in CI — where $TMPDIR is tmpfs — as two attribution tests that had
// handed `t.TempDir()` straight to `-trace-dir` and failed with "ready file
// never appeared: refusing the -trace-dir trace directory" while passing on a
// developer host. A green developer run is therefore NOT evidence that a
// fixture is durable; this assertion is.
func durableTempDir(t *testing.T) string {
	t.Helper()
	if dir := t.TempDir(); durableroot.Validate(dir) == "" {
		return dir
	}
	// $TMPDIR is tmpfs-backed here, so take the fallback base from the root the
	// gateway itself resolves — same override precedence
	// (BLESBOK_STATE_ROOT, then XDG_STATE_HOME, then HOME) —
	// and keep the fixture a SIBLING of <root> so a test never writes into the
	// fleet's real agent-records tree.
	root := durableroot.Resolve(os.Getenv)
	base := ""
	if root.Resolved() {
		base = filepath.Join(filepath.Dir(root.Path), "agent-records-test")
	} else if home, err := os.UserHomeDir(); err == nil && home != "" {
		// XDG_STATE_HOME can be volatile in the environment this runs in: a supervised
		// agent is given a tmpfs state area, so durableroot refuses it and there is no
		// resolved root to borrow a base from. HOME is the one disk-backed location
		// every environment has, and a positive fixture that cannot run is a false
		// FAILURE — it cost a planning step a whole review cycle, and the finding
		// against the plan was that the plan's own baseline claim was untrue.
		base = filepath.Join(home, ".local", "state", "agent-records-test")
	}
	if base == "" {
		t.Fatalf("no durable fixture root: %s is unusable (%s) and HOME names no directory; a positive gateway fixture needs a disk-backed root",
			durableroot.EnvVar, root.Refusal)
	}
	if err := os.MkdirAll(base, 0o700); err != nil {
		t.Fatalf("create durable temp base %s: %v", base, err)
	}
	dir, err := os.MkdirTemp(base, "t-")
	if err != nil {
		t.Fatalf("create durable temp dir under %s: %v", base, err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	if refusal := durableroot.Validate(dir); refusal != "" {
		t.Fatalf("the fallback fixture %s is itself refused by the production durability rule (%s); "+
			"a positive gateway fixture must satisfy the rule the gateway enforces, never be exempt from it", dir, refusal)
	}
	return dir
}

const testPolicy = `{
  "providers": {
    "vercel": {"api": "chat-completions", "base_url": "https://ai-gateway.vercel.sh/v1", "api_key_env": "AI_GATEWAY_API_KEY",
      "models": {"deepseek-flash-max": {"id": "deepseek/deepseek-v4.1-flash-1017", "context_window_tokens": 1048576, "parameters": {"reasoning": {"effort": "max"}}},
                 "claude-haiku-xhigh": {"id": "anthropic/claude-haiku-5.5", "context_window_tokens": 1000000, "parameters": {"reasoning": {"effort": "xhigh"}}}}},
    "openrouter": {"api": "chat-completions", "base_url": "https://openrouter.ai/api/v1", "api_key_env": "OPENROUTER_API_KEY",
      "models": {"deepseek-flash-max": {"id": "deepseek/deepseek-v4.1-flash-1017", "context_window_tokens": 1048576, "parameters": {"reasoning": {"effort": "max"}}}}}
  },
  "agents": {
    "router": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "deepseek-flash-max"}, {"provider": "openrouter", "model": "deepseek-flash-max"}]},
    "orchestrator": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "deepseek-flash-max"}, {"provider": "openrouter", "model": "deepseek-flash-max"}]},
    "planner": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "deepseek-flash-max"}]},
    "implementer": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "deepseek-flash-max"}]},
    "fixer": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "deepseek-flash-max"}]},
    "curator": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "deepseek-flash-max"}]},
    "plan-reviewer": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "claude-haiku-xhigh"}, {"provider": "openrouter", "model": "deepseek-flash-max"}]},
    "change-reviewer": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "claude-haiku-xhigh"}, {"provider": "openrouter", "model": "deepseek-flash-max"}]},
    "reviewer": {"selection": "preferred", "choices": [{"provider": "vercel", "model": "deepseek-flash-max"}, {"provider": "openrouter", "model": "deepseek-flash-max"}]}
  }
}`

const testToken = "gateway-cli-test-token-0123456789"

func writeTestPolicy(t *testing.T) string {
	t.Helper()
	serve := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`))
	}))
	t.Cleanup(serve.Close)
	path := filepath.Join(t.TempDir(), "agents.json")
	if err := os.WriteFile(path, []byte(strings.ReplaceAll(testPolicy, "https://ai-gateway.vercel.sh/v1", serve.URL)), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// writeTestReport publishes the COMPLETE live report a launch must present.
// Tests use a real artifact instead of an environment bypass, because no
// environment variable may skip the launch binding.
func writeTestReport(t *testing.T, cfg *modelrouter.Config) string {
	t.Helper()
	report := modelrouter.BuildReport(cfg, nil, modelrouter.ModeLive, time.Now())
	report.Providers = []modelrouter.ProviderReport{{
		Name: "vercel", Endpoint: "https://ai-gateway.vercel.sh/v1",
		FetchedAt: "2026-10-29T00:00:00Z", CatalogSHA256: strings.Repeat("a", 64),
	}}
	if len(report.Models) == 0 {
		t.Fatal("test policy produced no models; the report fixture would be incomplete")
	}
	path := filepath.Join(t.TempDir(), "model-validation-report.json")
	if err := report.Write(path); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestResolveChoiceFormatsAndRefusals(t *testing.T) {
	// Environment-only resolution: this test asserts the env-driven fallback
	// and refusal behaviour, so the local OpenCode service broker (which on a
	// fleet host holds the live keys) is disabled explicitly.
	t.Setenv("MODELROUTER_NO_SERVICE_BROKER", "1")
	path := writeTestPolicy(t)
	cfg, err := modelrouter.LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")

	for format, want := range map[string]string{
		"selector": "vercel/deepseek-flash-max#max",
		"fields":   "vercel\tdeepseek-flash-max\tmax",
		"flags":    "--opencode-model vercel/deepseek-flash-max --opencode-variant max",
	} {
		output := captureStdout(t, func() {
			if err := resolveAndPrint(cfg, "orchestrator", format); err != nil {
				t.Fatalf("%s: %v", format, err)
			}
		})
		if strings.TrimSpace(output) != want {
			t.Fatalf("%s output = %q; want %q", format, output, want)
		}
	}
	output := captureStdout(t, func() {
		if err := resolveAndPrint(cfg, "orchestrator", "json"); err != nil {
			t.Fatal(err)
		}
	})
	var decoded map[string]any
	if err := json.Unmarshal([]byte(output), &decoded); err != nil || decoded["provider"] != "vercel" || decoded["effort"] != "max" {
		t.Fatalf("json output = %s (%v)", output, err)
	}

	// Missing credential: fall through to the next provider.
	t.Setenv("AI_GATEWAY_API_KEY", "")
	if got := captureStdout(t, func() {
		if err := resolveAndPrint(cfg, "orchestrator", "selector"); err != nil {
			t.Fatal(err)
		}
	}); strings.TrimSpace(got) != "openrouter/deepseek-flash-max#max" {
		t.Fatalf("fallback selector = %q", got)
	}
	// No credentials at all: a named failure, never a guess.
	t.Setenv("OPENROUTER_API_KEY", "")
	if err := resolveAndPrint(cfg, "orchestrator", "selector"); err == nil ||
		!strings.Contains(err.Error(), "no available choice for role \"orchestrator\"") ||
		!strings.Contains(err.Error(), "AI_GATEWAY_API_KEY is not present") {
		t.Fatalf("error = %v", err)
	}
	// A cooldown file removes a provider without any network call.
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	cooldown := filepath.Join(t.TempDir(), "cooldown.txt")
	if err := os.WriteFile(cooldown, []byte("# comment\nvercel\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MODELROUTER_COOLDOWN_FILE", cooldown)
	if got := captureStdout(t, func() {
		if err := resolveAndPrint(cfg, "orchestrator", "selector"); err != nil {
			t.Fatal(err)
		}
	}); strings.TrimSpace(got) != "openrouter/deepseek-flash-max#max" {
		t.Fatalf("cooldown selector = %q", got)
	}
	if err := resolveAndPrint(cfg, "orchestrator", "bogus"); err == nil || !strings.Contains(err.Error(), "unknown -format") {
		t.Fatalf("bad format: %v", err)
	}
	if err := resolveAndPrint(cfg, "", "selector"); err == nil || !strings.Contains(err.Error(), "requires -role") {
		t.Fatalf("missing role: %v", err)
	}
	if err := resolveAndPrint(cfg, "unknown-role", "selector"); err == nil {
		t.Fatal("unknown role accepted")
	}
}

// captureStdout runs fn and returns everything it printed on stdout.
func captureStdout(t *testing.T, fn func()) string {
	t.Helper()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	original := os.Stdout
	os.Stdout = writer
	done := make(chan string, 1)
	go func() {
		data, _ := io.ReadAll(reader)
		done <- string(data)
	}()
	fn()
	os.Stdout = original
	writer.Close()
	return <-done
}

func TestGatewayTokenRefusals(t *testing.T) {
	t.Setenv(defaultTokenEnv, "")
	t.Setenv(alternateTokenEnv, "")
	if _, err := gatewayToken(defaultTokenEnv); err == nil || !strings.Contains(err.Error(), "no bearer token configured") {
		t.Fatalf("missing token: %v", err)
	}
	t.Setenv(alternateTokenEnv, "alternate-token-0123456789")
	if token, err := gatewayToken(defaultTokenEnv); err != nil || token != "alternate-token-0123456789" {
		t.Fatalf("alternate token: %q %v", token, err)
	}
	t.Setenv(defaultTokenEnv, "short")
	if _, err := gatewayToken(defaultTokenEnv); err == nil || !strings.Contains(err.Error(), "at least 16 characters") {
		t.Fatalf("short token: %v", err)
	}
	t.Setenv(defaultTokenEnv, "has whitespace in a long enough token")
	if _, err := gatewayToken(defaultTokenEnv); err == nil {
		t.Fatal("token with whitespace accepted")
	}
}

func TestServePublishesReadyFileAndRequiresAuth(t *testing.T) {
	path := writeTestPolicy(t)
	cfg, err := modelrouter.LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(defaultTokenEnv, testToken)
	readyFile := filepath.Join(t.TempDir(), "runtime", "gateway.json")
	reportPath := writeTestReport(t, cfg)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errorsCh := make(chan error, 1)
	traceDir := durableTempDir(t)
	go func() {
		errorsCh <- serveHTTP(ctx, serveOptions{config: cfg, listen: "127.0.0.1:0", readyFile: readyFile,
			reportPath: reportPath, tokenEnv: defaultTokenEnv, traceDir: traceDir})
	}()

	deadline := time.Now().Add(5 * time.Second)
	var document map[string]any
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(readyFile)
		if err == nil {
			if err := json.Unmarshal(data, &document); err != nil {
				t.Fatal(err)
			}
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if document == nil {
		t.Fatalf("ready file never appeared: %v", <-errorsCh)
	}
	url, _ := document["url"].(string)
	if !strings.HasPrefix(url, "http://127.0.0.1:") || document["pid"] == nil || document["start_ticks"] == nil {
		t.Fatalf("ready file document = %#v", document)
	}
	info, err := os.Stat(readyFile)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("ready file mode = %v", info.Mode().Perm())
	}

	// Unauthenticated is refused; authenticated succeeds.
	response, err := http.Get(url + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated health = %d", response.StatusCode)
	}
	request, _ := http.NewRequest(http.MethodGet, url+"/healthz", nil)
	request.Header.Set("Authorization", "Bearer "+testToken)
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("authenticated health = %d", response.StatusCode)
	}

	cancel()
	select {
	case err := <-errorsCh:
		if err != nil {
			t.Fatalf("serve: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not stop")
	}
}

func TestServeRefusesNonLoopbackListenerAndStaleReport(t *testing.T) {
	path := writeTestPolicy(t)
	cfg, err := modelrouter.LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(defaultTokenEnv, testToken)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	validReport := writeTestReport(t, cfg)
	if err := serveHTTP(ctx, serveOptions{config: cfg, listen: "0.0.0.0:0", readyFile: "", reportPath: validReport, tokenEnv: defaultTokenEnv, traceDir: durableTempDir(t)}); err == nil || !strings.Contains(err.Error(), "not loopback") {
		t.Fatalf("non-loopback listener: %v", err)
	}
	// An absent report refuses before listening.
	t.Setenv("MODEL_CATALOG_MODE", "")
	reportPath := filepath.Join(t.TempDir(), "absent.json")
	if err := serveHTTP(ctx, serveOptions{config: cfg, listen: "127.0.0.1:0", readyFile: "", reportPath: reportPath, tokenEnv: defaultTokenEnv, traceDir: durableTempDir(t)}); err == nil ||
		!strings.Contains(err.Error(), "missing or unreadable") {
		t.Fatalf("absent report: %v", err)
	}
	// A report for different configuration bytes is stale. The report also has
	// to be COMPLETE, so the
	// fixture declares one provider row; models come from the configuration.
	live := modelrouter.BuildReport(cfg, nil, modelrouter.ModeLive, time.Now())
	live.Providers = []modelrouter.ProviderReport{{
		Name: "vercel", Endpoint: "https://ai-gateway.vercel.sh/v1",
		FetchedAt: "2026-10-29T00:00:00Z", CatalogSHA256: strings.Repeat("a", 64),
	}}
	live.ConfigSHA256 = strings.Repeat("0", 64)
	reportPath = filepath.Join(t.TempDir(), "stale.json")
	if err := live.Write(reportPath); err != nil {
		t.Fatal(err)
	}
	if err := serveHTTP(ctx, serveOptions{config: cfg, listen: "127.0.0.1:0", readyFile: "", reportPath: reportPath, tokenEnv: defaultTokenEnv, traceDir: durableTempDir(t)}); err == nil ||
		!strings.Contains(err.Error(), "stale") {
		t.Fatalf("stale report: %v", err)
	}
	// A matching live report passes the binding.
	live.ConfigSHA256 = cfg.Digest()
	if err := live.Write(reportPath); err != nil {
		t.Fatal(err)
	}
	if err := serveHTTP(ctx, serveOptions{config: cfg, listen: "127.0.0.1:1", readyFile: "", reportPath: reportPath, tokenEnv: defaultTokenEnv, traceDir: durableTempDir(t)}); err == nil {
		t.Fatal("serve unexpectedly succeeded")
	} else if strings.Contains(err.Error(), "validation report") {
		t.Fatalf("matching report refused: %v", err)
	}
}

// TestNoEnvironmentVariableSkipsTheReportBinding pins the absence of an
// environment escape hatch: AGENTS_SKIP_VALIDATION_REPORT=1
// must not accept an absent, stale, or diagnostically failed report.
func TestNoEnvironmentVariableSkipsTheReportBinding(t *testing.T) {
	path := writeTestPolicy(t)
	cfg, err := modelrouter.LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(defaultTokenEnv, testToken)
	t.Setenv("MODEL_CATALOG_MODE", "")
	t.Setenv("AGENTS_SKIP_VALIDATION_REPORT", "1")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	absent := filepath.Join(t.TempDir(), "absent.json")
	if err := serveHTTP(ctx, serveOptions{config: cfg, listen: "127.0.0.1:0", readyFile: "", reportPath: absent, tokenEnv: defaultTokenEnv, traceDir: durableTempDir(t)}); err == nil ||
		!strings.Contains(err.Error(), "missing or unreadable") {
		t.Fatalf("the skip variable accepted an absent report: %v", err)
	}

	stale := modelrouter.BuildReport(cfg, nil, modelrouter.ModeLive, time.Now())
	stale.Providers = []modelrouter.ProviderReport{{
		Name: "vercel", Endpoint: "https://ai-gateway.vercel.sh/v1",
		FetchedAt: "2026-10-29T00:00:00Z", CatalogSHA256: strings.Repeat("a", 64),
	}}
	stale.ConfigSHA256 = strings.Repeat("0", 64)
	stalePath := filepath.Join(t.TempDir(), "stale.json")
	if err := stale.Write(stalePath); err != nil {
		t.Fatal(err)
	}
	if err := serveHTTP(ctx, serveOptions{config: cfg, listen: "127.0.0.1:0", readyFile: "", reportPath: stalePath, tokenEnv: defaultTokenEnv, traceDir: durableTempDir(t)}); err == nil ||
		!strings.Contains(err.Error(), "stale") {
		t.Fatalf("the skip variable accepted a stale report: %v", err)
	}

	failed := modelrouter.BuildReport(cfg, nil, modelrouter.ModeLive, time.Now())
	failed.Providers = stale.Providers
	failed.Diagnostics = []string{"vercel: catalog fetch failed"}
	failedPath := filepath.Join(t.TempDir(), "failed.json")
	if err := failed.Write(failedPath); err != nil {
		t.Fatal(err)
	}
	if err := serveHTTP(ctx, serveOptions{config: cfg, listen: "127.0.0.1:0", readyFile: "", reportPath: failedPath, tokenEnv: defaultTokenEnv, traceDir: durableTempDir(t)}); err == nil ||
		!strings.Contains(err.Error(), "diagnostic failure") {
		t.Fatalf("the skip variable accepted a failed report: %v", err)
	}
}

func TestReadyFileRefusesToBeWorldReadable(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nested", "ready.json")
	if err := writeReadyFile(path, "http://127.0.0.1:1", "/tmp/trace", modelrouter.Attribution{}, false); err != nil {
		t.Fatalf("writeReadyFile: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %v", info.Mode().Perm())
	}
	directory, err := os.Stat(filepath.Dir(path))
	if err != nil || directory.Mode().Perm() != 0o700 {
		t.Fatalf("directory mode = %v", directory.Mode().Perm())
	}
}

// TestResolveChoiceRefusalTextPreferredCharacterization freezes the EXACT
// refusal text the resolver emits for a `preferred` role, captured on the
// unmodified CLI before the selection refactor. Once green this body is FROZEN:
// it is the byte-identity the router-side rewrite must preserve, and the
// cooldown reason it pins is the contract the CLI hands to that rewrite.
func TestResolveChoiceRefusalTextPreferredCharacterization(t *testing.T) {
	t.Setenv("MODELROUTER_NO_SERVICE_BROKER", "1")
	t.Setenv("MODELROUTER_COOLDOWN_FILE", filepath.Join(t.TempDir(), "absent-cooldown.txt"))
	t.Setenv("AI_GATEWAY_API_KEY", "")
	t.Setenv("OPENROUTER_API_KEY", "")
	path := writeTestPolicy(t)
	cfg, err := modelrouter.LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	const wantNoCredential = `no available choice for role "orchestrator"; skipped: vercel/deepseek-flash-max (credential AI_GATEWAY_API_KEY is not present); openrouter/deepseek-flash-max (credential OPENROUTER_API_KEY is not present)`
	err = resolveAndPrint(cfg, "orchestrator", "selector")
	if err == nil || err.Error() != wantNoCredential {
		t.Fatalf("refusal = %v; want %q", err, wantNoCredential)
	}

	// A provider on the cooldown file is reported with its own reason, and the
	// other provider's missing credential with its own.
	cooldown := filepath.Join(t.TempDir(), "cooldown.txt")
	if err := os.WriteFile(cooldown, []byte("# comment\nvercel\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MODELROUTER_COOLDOWN_FILE", cooldown)
	const wantCooldown = `no available choice for role "orchestrator"; skipped: vercel/deepseek-flash-max (provider is cooling down); openrouter/deepseek-flash-max (credential OPENROUTER_API_KEY is not present)`
	err = resolveAndPrint(cfg, "orchestrator", "selector")
	if err == nil || err.Error() != wantCooldown {
		t.Fatalf("cooldown refusal = %v; want %q", err, wantCooldown)
	}
}

// writeTestPolicyWithSelection writes the shared policy with the orchestrator's
// selection mode set to mode. It asserts the PARSED document actually carries
// that mode, so a silent no-op rewrite cannot make a random-mode assertion
// vacuously true.
func writeTestPolicyWithSelection(t *testing.T, mode string) string {
	t.Helper()
	const original = `"orchestrator": {"selection": "preferred"`
	document := strings.Replace(testPolicy, original, `"orchestrator": {"selection": "`+mode+`"`, 1)
	if document == testPolicy {
		t.Fatalf("policy rewrite to %q did not change the document", mode)
	}
	serve := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`))
	}))
	t.Cleanup(serve.Close)
	path := filepath.Join(t.TempDir(), "agents.json")
	if err := os.WriteFile(path, []byte(strings.ReplaceAll(document, "https://ai-gateway.vercel.sh/v1", serve.URL)), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := modelrouter.LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Agents["orchestrator"].Selection; got != mode {
		t.Fatalf("orchestrator selection = %q; the %q fixture did not take effect", got, mode)
	}
	return path
}

// TestResolveChoiceHonoursSelectionAcrossSeeds is AC1's executable form: over
// distinct seeds a `random` role yields BOTH configured providers, while a
// `preferred` role always yields the first.
func TestResolveChoiceHonoursSelectionAcrossSeeds(t *testing.T) {
	t.Setenv("MODELROUTER_NO_SERVICE_BROKER", "1")
	t.Setenv("MODELROUTER_COOLDOWN_FILE", filepath.Join(t.TempDir(), "absent-cooldown.txt"))
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	randomCfg, err := modelrouter.LoadFile(writeTestPolicyWithSelection(t, "random"))
	if err != nil {
		t.Fatal(err)
	}
	preferredCfg, err := modelrouter.LoadFile(writeTestPolicy(t))
	if err != nil {
		t.Fatal(err)
	}

	seen := map[string]int{}
	for seed := int64(0); seed < 80; seed++ {
		var printErr error
		output := captureStdout(t, func() {
			printErr = resolveAndPrint(randomCfg, "orchestrator", "selector", modelrouter.WithRandSource(seed))
		})
		if printErr != nil {
			t.Fatalf("random seed %d: %v", seed, printErr)
		}
		seen[strings.TrimSpace(output)]++
	}
	if seen["vercel/deepseek-flash-max#max"] == 0 || seen["openrouter/deepseek-flash-max#max"] == 0 {
		t.Fatalf("random selection never yielded both configured providers: %#v", seen)
	}

	for seed := int64(0); seed < 80; seed++ {
		var printErr error
		output := captureStdout(t, func() {
			printErr = resolveAndPrint(preferredCfg, "orchestrator", "selector", modelrouter.WithRandSource(seed))
		})
		if printErr != nil {
			t.Fatalf("preferred seed %d: %v", seed, printErr)
		}
		if got := strings.TrimSpace(output); got != "vercel/deepseek-flash-max#max" {
			t.Fatalf("preferred seed %d = %q; a preferred role must always yield the first choice", seed, got)
		}
	}
}

// TestResolveChoiceThroughProductionCredentialBroker pins the resolver's
// PRODUCTION credential path: with no environment key at all it must reach the
// local OpenCode service store over loopback and still resolve the first
// provider. It is the only broker-enabled CLI test.
func TestResolveChoiceThroughProductionCredentialBroker(t *testing.T) {
	const password = "service-password-0123456789"
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/credential" {
			t.Errorf("broker request = %s %s; want GET /api/credential", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		user, supplied, ok := r.BasicAuth()
		if !ok || user != "opencode" || supplied != password {
			t.Errorf("broker basic auth = %q/%q ok=%t", user, supplied, ok)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":[{"integrationID":"vercel","active":true,"value":{"type":"key","key":"vercel-brokered-key-0001"}}]}`))
	}))
	t.Cleanup(service.Close)
	registration := filepath.Join(t.TempDir(), "service.json")
	if err := os.WriteFile(registration, []byte(`{"url":"`+service.URL+`","password":"`+password+`"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("MODELROUTER_NO_SERVICE_BROKER", "")
	t.Setenv("MODELROUTER_COOLDOWN_FILE", filepath.Join(t.TempDir(), "absent-cooldown.txt"))
	t.Setenv("AI_GATEWAY_API_KEY", "")
	t.Setenv("OPENROUTER_API_KEY", "")
	t.Setenv("OPENCODE_SOURCE_REGISTRATION", registration)
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("HOME", t.TempDir())

	cfg, err := modelrouter.LoadFile(writeTestPolicy(t))
	if err != nil {
		t.Fatal(err)
	}
	var printErr error
	output := captureStdout(t, func() { printErr = resolveAndPrint(cfg, "orchestrator", "selector") })
	if printErr != nil {
		t.Fatalf("brokered resolve: %v", printErr)
	}
	if got := strings.TrimSpace(output); got != "vercel/deepseek-flash-max#max" {
		t.Fatalf("brokered selector = %q; want vercel/deepseek-flash-max#max", got)
	}
}

// TestResolveChoiceRefusalTextRandomMatchesPreferred pins AC2/AC3 on the router
// path: a `random` role's refusal must be byte-identical to the `preferred`
// characterization frozen on the unmodified CLI.
func TestResolveChoiceRefusalTextRandomMatchesPreferred(t *testing.T) {
	t.Setenv("MODELROUTER_NO_SERVICE_BROKER", "1")
	t.Setenv("MODELROUTER_COOLDOWN_FILE", filepath.Join(t.TempDir(), "absent-cooldown.txt"))
	t.Setenv("AI_GATEWAY_API_KEY", "")
	t.Setenv("OPENROUTER_API_KEY", "")
	cfg, err := modelrouter.LoadFile(writeTestPolicyWithSelection(t, "random"))
	if err != nil {
		t.Fatal(err)
	}
	const wantNoCredential = `no available choice for role "orchestrator"; skipped: vercel/deepseek-flash-max (credential AI_GATEWAY_API_KEY is not present); openrouter/deepseek-flash-max (credential OPENROUTER_API_KEY is not present)`
	for seed := int64(0); seed < 20; seed++ {
		err := resolveAndPrint(cfg, "orchestrator", "selector", modelrouter.WithRandSource(seed))
		if err == nil || err.Error() != wantNoCredential {
			t.Fatalf("random seed %d refusal = %v; want %q", seed, err, wantNoCredential)
		}
	}

	cooldown := filepath.Join(t.TempDir(), "cooldown.txt")
	if err := os.WriteFile(cooldown, []byte("# comment\nvercel\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MODELROUTER_COOLDOWN_FILE", cooldown)
	const wantCooldown = `no available choice for role "orchestrator"; skipped: vercel/deepseek-flash-max (provider is cooling down); openrouter/deepseek-flash-max (credential OPENROUTER_API_KEY is not present)`
	for seed := int64(0); seed < 20; seed++ {
		err := resolveAndPrint(cfg, "orchestrator", "selector", modelrouter.WithRandSource(seed))
		if err == nil || err.Error() != wantCooldown {
			t.Fatalf("random seed %d cooldown refusal = %v; want %q", seed, err, wantCooldown)
		}
	}
}

// TestResolveChoiceCooldownFileSkipsAndRecovers pins AC2 end to end through the
// CLI's file-backed lookup: every seed resolves the second provider while the
// file names the first, and the first is chosen again once the file no longer
// lists it.
func TestResolveChoiceCooldownFileSkipsAndRecovers(t *testing.T) {
	t.Setenv("MODELROUTER_NO_SERVICE_BROKER", "1")
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	randomCfg, err := modelrouter.LoadFile(writeTestPolicyWithSelection(t, "random"))
	if err != nil {
		t.Fatal(err)
	}
	preferredCfg, err := modelrouter.LoadFile(writeTestPolicy(t))
	if err != nil {
		t.Fatal(err)
	}

	cooldown := filepath.Join(t.TempDir(), "cooldown.txt")
	if err := os.WriteFile(cooldown, []byte("# comment\nvercel\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MODELROUTER_COOLDOWN_FILE", cooldown)
	for seed := int64(0); seed < 80; seed++ {
		var printErr error
		output := captureStdout(t, func() {
			printErr = resolveAndPrint(randomCfg, "orchestrator", "selector", modelrouter.WithRandSource(seed))
		})
		if printErr != nil {
			t.Fatalf("seed %d: %v", seed, printErr)
		}
		if got := strings.TrimSpace(output); got != "openrouter/deepseek-flash-max#max" {
			t.Fatalf("seed %d = %q; a listed provider must never be chosen", seed, got)
		}
	}

	// Recovery: with nothing listed, the skipped provider is eligible again.
	if err := os.WriteFile(cooldown, []byte("# comment\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	for seed := int64(0); seed < 80; seed++ {
		var printErr error
		output := captureStdout(t, func() {
			printErr = resolveAndPrint(randomCfg, "orchestrator", "selector", modelrouter.WithRandSource(seed))
		})
		if printErr != nil {
			t.Fatalf("seed %d after clearing the file: %v", seed, printErr)
		}
		seen[strings.TrimSpace(output)]++
	}
	if seen["vercel/deepseek-flash-max#max"] == 0 || seen["openrouter/deepseek-flash-max#max"] == 0 {
		t.Fatalf("recovery did not restore both providers: %#v", seen)
	}
	// The exact recovered string, deterministically, on the preferred fixture.
	var printErr error
	output := captureStdout(t, func() { printErr = resolveAndPrint(preferredCfg, "orchestrator", "selector") })
	if printErr != nil {
		t.Fatalf("preferred recovery: %v", printErr)
	}
	if got := strings.TrimSpace(output); got != "vercel/deepseek-flash-max#max" {
		t.Fatalf("preferred recovery = %q; want vercel/deepseek-flash-max#max", got)
	}
}

// TestResolveChoiceFormatRoundTrip pins AC4: every -format renders the SAME
// ResolvedProfile the router resolved for that seed, with the exact strings the
// CLI has always emitted.
func TestResolveChoiceFormatRoundTrip(t *testing.T) {
	t.Setenv("MODELROUTER_NO_SERVICE_BROKER", "1")
	t.Setenv("MODELROUTER_COOLDOWN_FILE", filepath.Join(t.TempDir(), "absent-cooldown.txt"))
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	cfg, err := modelrouter.LoadFile(writeTestPolicyWithSelection(t, "random"))
	if err != nil {
		t.Fatal(err)
	}
	for _, seed := range []int64{0, 1, 2, 7, 41} {
		profile, skipped, err := modelrouter.NewRouter(cfg, modelrouter.WithRandSource(seed)).ResolveChoice("orchestrator")
		if err != nil || len(skipped) != 0 {
			t.Fatalf("seed %d reference resolve: %v %#v", seed, err, skipped)
		}
		effort := profile.Effort()
		for format, want := range map[string]string{
			"selector": profile.Provider + "/" + profile.Profile + "#" + effort,
			"fields":   profile.Provider + "\t" + profile.Profile + "\t" + effort,
			"flags":    "--opencode-model " + profile.Provider + "/" + profile.Profile + " --opencode-variant " + effort,
		} {
			var printErr error
			output := captureStdout(t, func() {
				printErr = resolveAndPrint(cfg, "orchestrator", format, modelrouter.WithRandSource(seed))
			})
			if printErr != nil {
				t.Fatalf("seed %d %s: %v", seed, format, printErr)
			}
			if got := strings.TrimSpace(output); got != want {
				t.Fatalf("seed %d %s = %q; want %q", seed, format, got, want)
			}
		}
		var printErr error
		output := captureStdout(t, func() {
			printErr = resolveAndPrint(cfg, "orchestrator", "json", modelrouter.WithRandSource(seed))
		})
		if printErr != nil {
			t.Fatalf("seed %d json: %v", seed, printErr)
		}
		var decoded map[string]any
		if err := json.Unmarshal([]byte(output), &decoded); err != nil {
			t.Fatalf("seed %d json = %s (%v)", seed, output, err)
		}
		if decoded["provider"] != profile.Provider || decoded["profile"] != profile.Profile ||
			decoded["model"] != profile.ModelID || decoded["effort"] != effort || decoded["role"] != "orchestrator" {
			t.Fatalf("seed %d json = %#v; want %#v", seed, decoded, profile)
		}
	}
}

// TestGatewayBuildIdentityIsStampedAndTheLogLineHasOneOwner pins the two
// structural facts depends on.
//
// First, the human gateway.log line must be RENDERED BY the modelrouter package:
// the machine-readable per-attempt record is a projection of the same
// RoutingEvent, so a format re-implemented here could silently drift while the
// package's parity test kept passing.
//
// Second, buildDate and buildRevision must remain the package-level vars scripts/build.sh
// stamps with -ldflags -X. A const (or a renamed var) cannot be stamped, and the
// failure is SILENT: every record would claim build "unknown" while the build
// succeeded. The scripts/build.sh assertion is what ties the two spellings together.
func TestGatewayBuildIdentityIsStampedAndTheLogLineHasOneOwner(t *testing.T) {
	identity := gatewayBuildIdentity()
	if identity.Gateway != "modelrouter" {
		t.Fatalf("build identity gateway = %q; want %q", identity.Gateway, "modelrouter")
	}
	if identity.BuildDate == "" || identity.BuildRevision == "" {
		t.Fatalf("build stamp must never be empty: date=%q revision=%q", identity.BuildDate, identity.BuildRevision)
	}
	// An unstamped `go test` build leaves both at their declared defaults.
	if buildDate != "unknown" || buildRevision != "unknown" {
		t.Fatalf("unstamped defaults changed: date=%q revision=%q (scripts/build.sh sets these via -ldflags -X)", buildDate, buildRevision)
	}
	if identity.PID != os.Getpid() {
		t.Fatalf("build identity pid = %d; want this process %d", identity.PID, os.Getpid())
	}

	makefile, err := os.ReadFile(filepath.Join("..", "..", "scripts", "build.sh"))
	if err != nil {
		t.Fatalf("scripts/build.sh is not readable: %v", err)
	}
	for _, stamp := range []string{
		"-X main.buildDate=$build_date",
		"-X main.buildRevision=$build_revision",
	} {
		if !strings.Contains(string(makefile), stamp) {
			t.Fatalf("scripts/build.sh no longer passes %s to the gateway build; the record's build identity would silently be \"unknown\"", stamp)
		}
	}

	source, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatalf("main.go is not readable: %v", err)
	}
	if !strings.Contains(string(source), "event.LogLine()") {
		t.Fatal("main.go no longer renders the gateway.log line through modelrouter's RoutingEvent.LogLine(); " +
			"the human line and the machine record would no longer be the same measurement")
	}
	if strings.Contains(string(source), "ts=%s req_id=%s") {
		t.Fatal("main.go re-implements the gateway.log format inline; it must come from RoutingEvent.LogLine()")
	}
}

// TestServeWritesPerAttemptRecordsToTheTraceDirectory is the end-to-end
// counterpart of the modelrouter package's parity tests: it proves the REAL
// gateway wires the per-attempt recorder to the trace directory, stamps the
// build identity, and writes both machine-readable artifacts for a failed call
func TestServeWritesPerAttemptRecordsToTheTraceDirectory(t *testing.T) {
	// An upstream that heartbeats and then ends without [DONE]: the failure
	// happens on an established, heartbeating stream.
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, ": keep-alive\n\n: keep-alive\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}))
	t.Cleanup(upstream.Close)
	policy := strings.ReplaceAll(testPolicy, "https://ai-gateway.vercel.sh/v1", upstream.URL)
	policy = strings.ReplaceAll(policy, "https://openrouter.ai/api/v1", upstream.URL)
	path := filepath.Join(t.TempDir(), "agents.json")
	if err := os.WriteFile(path, []byte(policy), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := modelrouter.LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	traceDir := durableTempDir(t)
	t.Setenv("MODELROUTER_TRACE_DIR", traceDir)
	t.Setenv(defaultTokenEnv, testToken)
	// Hermetic credentials: this test asserts ONE RECORD PER ATTEMPT, so both
	// configured providers must be ELIGIBLE. The credential broker is disabled
	// and both keys set explicitly, because the broker holds live keys on a
	// fleet host and none in CI — there every choice was skipped, so the call
	// recorded a single zero-attempt entry and this assertion counted 1 where
	// it wanted one per attempt.
	t.Setenv("MODELROUTER_NO_SERVICE_BROKER", "1")
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	readyFile := filepath.Join(t.TempDir(), "runtime", "gateway.json")
	reportPath := writeTestReport(t, cfg)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errorsCh := make(chan error, 1)
	go func() {
		errorsCh <- serveHTTP(ctx, serveOptions{config: cfg, listen: "127.0.0.1:0", readyFile: readyFile,
			reportPath: reportPath, tokenEnv: defaultTokenEnv})
	}()

	deadline := time.Now().Add(5 * time.Second)
	var document map[string]any
	for time.Now().Before(deadline) {
		data, readErr := os.ReadFile(readyFile)
		if readErr == nil {
			if unmarshalErr := json.Unmarshal(data, &document); unmarshalErr != nil {
				t.Fatal(unmarshalErr)
			}
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if document == nil {
		t.Fatalf("ready file never appeared: %v", <-errorsCh)
	}
	url, _ := document["url"].(string)

	body, _ := json.Marshal(map[string]any{
		"model":    "orchestrator/deepseek-flash-max",
		"stream":   true,
		"messages": []map[string]any{{"role": "user", "content": "hi"}},
	})
	request, _ := http.NewRequest(http.MethodPost, url+"/v1/chat/completions", strings.NewReader(string(body)))
	request.Header.Set("Authorization", "Bearer "+testToken)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, response.Body)
	response.Body.Close()
	if response.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d; want 502", response.StatusCode)
	}

	cancel()
	select {
	case err := <-errorsCh:
		if err != nil {
			t.Fatalf("serve: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not stop")
	}

	// One record per ATTEMPT, each carrying the measured facts the human log
	// line carries plus the gateway's own contract and build identity.
	data, err := os.ReadFile(filepath.Join(traceDir, "attempts.jsonl"))
	if err != nil {
		entries, _ := os.ReadDir(traceDir)
		names := []string{}
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		t.Fatalf("attempts.jsonl missing: %v; trace dir has %v", err, names)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 2 {
		t.Fatalf("attempt records = %d; want one per attempt", len(lines))
	}
	for index, line := range lines {
		var record modelrouter.AttemptRecord
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("attempt record %d is not valid JSON: %v", index+1, err)
		}
		if record.Error == nil || record.Error.Kind != modelrouter.StreamFailureMissingDone {
			t.Fatalf("attempt %d error = %+v; want kind %q", index+1, record.Error, modelrouter.StreamFailureMissingDone)
		}
		if record.Heartbeats != 2 {
			t.Fatalf("attempt %d heartbeats = %d; want the 2 measured", index+1, record.Heartbeats)
		}
		if record.RequestID == "" || record.StartedAt == "" || record.EndedAt == "" {
			t.Fatalf("attempt %d lacks correlation/timing: %+v", index+1, record)
		}
		if record.Build.Gateway != "modelrouter" || record.Build.PID != os.Getpid() {
			t.Fatalf("attempt %d build identity = %+v; want this gateway", index+1, record.Build)
		}
		if record.Deadlines.TotalCallDeadline != modelrouter.DefaultTimeouts().TotalCallDeadline.String() {
			t.Fatalf("attempt %d deadlines = %+v; want the effective contract", index+1, record.Deadlines)
		}
		if record.Skipped == nil {
			t.Fatalf("attempt %d serialised skipped_providers as null", index+1)
		}
	}

	// The caller-visible failure row carries the same measured facts.
	errorData, err := os.ReadFile(filepath.Join(traceDir, "errors.jsonl"))
	if err != nil {
		t.Fatalf("errors.jsonl missing: %v", err)
	}
	var failure modelrouter.ErrorRecord
	if err := json.Unmarshal([]byte(strings.TrimSpace(string(errorData))), &failure); err != nil {
		t.Fatalf("error record is not valid JSON: %v", err)
	}
	if failure.Heartbeats != 2 || failure.Terminal != "truncated" {
		t.Fatalf("error record facts = %d/%q; want 2/truncated", failure.Heartbeats, failure.Terminal)
	}
	if failure.FailureKind != modelrouter.StreamFailureMissingDone || failure.FailureMessage == "" {
		t.Fatalf("error record failure detail = %q/%q; want kind %q and a message",
			failure.FailureKind, failure.FailureMessage, modelrouter.StreamFailureMissingDone)
	}
}

// TestServeCreatesDefaultTraceDirectoryBeforeFirstAttempt covers the
// default-path case. The fleet pins no MODELROUTER_TRACE_DIR, so the gateway
// writes under <durable root>/traces/<pid>, a path that does not
// exist when it starts. A failing first request must still leave its
// per-attempt record; creating the directory only when a payload is recorded is
// too late for a streaming attempt, which reaches attempts.jsonl first.
func TestServeCreatesDefaultTraceDirectoryBeforeFirstAttempt(t *testing.T) {
	// the default is the DURABLE root, not $TMPDIR. Pin the
	// canonical root at a temp dir so the test never writes the real fleet
	// state, and assert the resolved path is under it.
	traceRoot := durableTempDir(t)
	t.Setenv("TMPDIR", filepath.Join(traceRoot, "scratch"))
	t.Setenv("MODELROUTER_TRACE_DIR", "")
	t.Setenv("BLESBOK_STATE_ROOT", traceRoot)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(upstream.Close)
	policy := strings.ReplaceAll(testPolicy, "https://ai-gateway.vercel.sh/v1", upstream.URL)
	policy = strings.ReplaceAll(policy, "https://openrouter.ai/api/v1", upstream.URL)
	policyPath := filepath.Join(t.TempDir(), "agents.json")
	if err := os.WriteFile(policyPath, []byte(policy), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := modelrouter.LoadFile(policyPath)
	if err != nil {
		t.Fatal(err)
	}

	traceDir := filepath.Join(traceRoot, "traces", strconv.Itoa(os.Getpid()))
	if _, statErr := os.Stat(traceDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("precondition: default trace directory already exists (%v)", statErr)
	}

	t.Setenv(defaultTokenEnv, testToken)
	// Same hermetic-credential requirement as the per-attempt test above: both
	// providers must be eligible, or the single zero-attempt record stands in
	// for the per-provider records this assertion counts.
	t.Setenv("MODELROUTER_NO_SERVICE_BROKER", "1")
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	readyFile := filepath.Join(t.TempDir(), "runtime", "gateway.json")
	reportPath := writeTestReport(t, cfg)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errorsCh := make(chan error, 1)
	go func() {
		errorsCh <- serveHTTP(ctx, serveOptions{config: cfg, listen: "127.0.0.1:0", readyFile: readyFile,
			reportPath: reportPath, tokenEnv: defaultTokenEnv})
	}()

	deadline := time.Now().Add(5 * time.Second)
	var document map[string]any
	for time.Now().Before(deadline) {
		data, readErr := os.ReadFile(readyFile)
		if readErr == nil {
			if unmarshalErr := json.Unmarshal(data, &document); unmarshalErr != nil {
				t.Fatal(unmarshalErr)
			}
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if document == nil {
		t.Fatalf("ready file never appeared: %v", <-errorsCh)
	}
	url, _ := document["url"].(string)

	body, _ := json.Marshal(map[string]any{
		"model":    "orchestrator/deepseek-flash-max",
		"stream":   true,
		"messages": []map[string]any{{"role": "user", "content": "hi"}},
	})
	request, _ := http.NewRequest(http.MethodPost, url+"/v1/chat/completions", strings.NewReader(string(body)))
	request.Header.Set("Authorization", "Bearer "+testToken)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, response.Body)
	response.Body.Close()
	if response.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d; want 502", response.StatusCode)
	}

	cancel()
	select {
	case err := <-errorsCh:
		if err != nil {
			t.Fatalf("serve: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not stop")
	}

	data, err := os.ReadFile(filepath.Join(traceDir, "attempts.jsonl"))
	if err != nil {
		entries, _ := os.ReadDir(traceRoot)
		names := []string{}
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		t.Fatalf("attempts.jsonl missing from the default trace path: %v; %s has %v", err, traceRoot, names)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 2 {
		t.Fatalf("attempt records = %d; want one per attempted provider", len(lines))
	}
	for index, line := range lines {
		var record modelrouter.AttemptRecord
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("attempt record %d is not valid JSON: %v", index+1, err)
		}
		if record.RequestID == "" {
			t.Fatalf("attempt record %d has no join key: %+v", index+1, record)
		}
	}
}

// TestServeRefusesATraceDirectoryThatIsNotDurable is the discriminating leg for
// BEFORE this fix `serveHTTP` accepted any
// non-empty options.traceDir and the resolver returned MODELROUTER_TRACE_DIR
// verbatim, so a gateway could start and write calls/errors/attempts/payloads
// to tmpfs — or into a checkout-local `.artifacts` tree a worktree sweep
// deletes. Every source is exercised separately, and each case also asserts
// that the refusal happened BEFORE any directory was created: a refusal that
// still wrote a record would be the same defect with a message attached.
func TestServeRefusesATraceDirectoryThatIsNotDurable(t *testing.T) {
	path := writeTestPolicy(t)
	cfg, err := modelrouter.LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(defaultTokenEnv, testToken)
	reportPath := writeTestReport(t, cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	volatile := filepath.Join("/tmp", "modelrouter-trace-7729-refused")
	_ = os.RemoveAll(volatile)

	cases := []struct {
		name       string
		traceDir   string
		envPin     string
		wantSource string
		wantToken  string
	}{
		{name: "the -trace-dir flag", traceDir: volatile, wantSource: "-trace-dir", wantToken: "volatile-root"},
		{name: "the MODELROUTER_TRACE_DIR pin", envPin: volatile, wantSource: "MODELROUTER_TRACE_DIR", wantToken: "volatile-root"},
		{
			name:       "a checkout-local pin",
			envPin:     "/home/u/worktree/.artifacts/modelrouter-trace",
			wantSource: "MODELROUTER_TRACE_DIR",
			wantToken:  "checkout-local",
		},
		{name: "a relative flag", traceDir: "modelrouter-trace", wantSource: "-trace-dir", wantToken: "relative-root"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("MODELROUTER_TRACE_DIR", tc.envPin)
			err := serveHTTP(ctx, serveOptions{config: cfg, listen: "127.0.0.1:0", readyFile: "",
				reportPath: reportPath, tokenEnv: defaultTokenEnv, traceDir: tc.traceDir})
			if err == nil {
				t.Fatalf("the gateway started with a %s trace directory", tc.wantToken)
			}
			if !strings.Contains(err.Error(), tc.wantToken) {
				t.Fatalf("refusal = %v; want the %q token", err, tc.wantToken)
			}
			if !strings.Contains(err.Error(), tc.wantSource) {
				t.Fatalf("refusal = %v; want it to name %s", err, tc.wantSource)
			}
			if _, statErr := os.Stat(volatile); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("the refused trace directory was created anyway: %v", statErr)
			}
		})
	}
}

// TestModelRouterReadyFileParentIdentity pins the producer half of
// the ready-file declaration: the gateway publishes its FIRST PARENT's identity,
// and an unreadable parent publishes 0/"0" rather than a guess — which the daemon
// then refuses gateway_ready_mismatch.
func TestModelRouterReadyFileParentIdentity(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ready-parent.json")
	if err := writeReadyFile(path, "http://127.0.0.1:1", "/tmp/trace", modelrouter.Attribution{}, false); err != nil {
		t.Fatalf("writeReadyFile: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read ready file: %v", err)
	}
	var document map[string]any
	if err := json.Unmarshal(data, &document); err != nil {
		t.Fatalf("decode ready file: %v", err)
	}
	parentPID, ok := document["parent_pid"].(float64)
	if !ok || int(parentPID) != os.Getppid() {
		t.Fatalf("parent_pid = %v, want this process's parent %d", document["parent_pid"], os.Getppid())
	}
	parentTicks, ok := document["parent_start_ticks"].(string)
	if !ok || parentTicks == "" || parentTicks == "0" {
		t.Fatalf("parent_start_ticks = %v, want the live parent's non-zero ticks", document["parent_start_ticks"])
	}
	if _, err := strconv.ParseUint(parentTicks, 10, 64); err != nil {
		t.Fatalf("parent_start_ticks %q is not numeric: %v", parentTicks, err)
	}
	// The gateway's OWN start ticks are still published alongside the parent's.
	ownTicks, ok := document["start_ticks"].(string)
	if !ok || ownTicks == "" || ownTicks == "0" {
		t.Fatalf("start_ticks = %v, want the gateway's own non-zero ticks", document["start_ticks"])
	}

	// An unreadable parent publishes 0 — never a fabricated tick value.
	if ticks := readyFileParentTicks(4194305); ticks != "0" {
		t.Fatalf("an unreadable parent must publish clocks 0, got %q", ticks)
	}
}

func TestStandaloneCustomRoleResolution(t *testing.T) {
	t.Setenv("MODELROUTER_NO_SERVICE_BROKER", "1")
	t.Setenv("MODELROUTER_COOLDOWN_FILE", "")
	t.Setenv("AI_GATEWAY_API_KEY", "synthetic-test-key")
	if err := run([]string{"-config", "../../examples/agents.json", "-resolve-choice", "-role", "assistant", "-format", "json"}); err != nil {
		t.Fatalf("standalone role resolution: %v", err)
	}
}
