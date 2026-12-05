// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const testGatewayToken = "gateway-test-token-0123456789"

func newTestServer(t *testing.T) (*Server, *upstreamRecorder, *routerFixture) {
	t.Helper()
	fixture := newRouterFixture(t)
	server, err := NewServer(fixture.cfg, fixture.router, testGatewayToken)
	if err != nil {
		t.Fatalf("server: %v", err)
	}
	return server, fixture.vercel, fixture
}

func doRequest(handler http.Handler, method, path, token, body string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder
}

func TestServerRequiresBearerOnEveryRoute(t *testing.T) {
	server, _, _ := newTestServer(t)
	handler := server.Handler()
	for _, route := range []struct{ method, path, body string }{
		{http.MethodGet, "/healthz", ""},
		{http.MethodGet, "/v1/models", ""},
		{http.MethodPost, "/v1/chat/completions", `{"model":"orchestrator/deepseek-flash-max","messages":[]}`},
	} {
		for _, token := range []string{"", "wrong-token"} {
			recorder := doRequest(handler, route.method, route.path, token, route.body)
			if recorder.Code != http.StatusUnauthorized {
				t.Fatalf("%s %s with token %q = %d", route.method, route.path, token, recorder.Code)
			}
			if !strings.Contains(recorder.Body.String(), "unauthorized") {
				t.Fatalf("body = %s", recorder.Body.String())
			}
		}
		recorder := doRequest(handler, route.method, route.path, testGatewayToken, route.body)
		if recorder.Code == http.StatusUnauthorized {
			t.Fatalf("%s %s rejected the configured token", route.method, route.path)
		}
	}
	if recorder := doRequest(handler, http.MethodGet, "/healthz", testGatewayToken, ""); recorder.Code != http.StatusOK ||
		!strings.Contains(recorder.Body.String(), `"status":"ok"`) {
		t.Fatalf("health = %d %s", recorder.Code, recorder.Body.String())
	}
}

// TestModelsRouteMatchesCoordinatorCatalogContract pins the /v1/models shape
// against the struct a catalog consumer decodes
// (ocFetchModelRouterCatalog): a `data` array of entries carrying `id`, an
// optional `reasoning.supported_efforts`, and optional `variants[].id`.
func TestModelsRouteMatchesCoordinatorCatalogContract(t *testing.T) {
	server, _, _ := newTestServer(t)
	recorder := doRequest(server.Handler(), http.MethodGet, "/v1/models", testGatewayToken, "")
	if recorder.Code != http.StatusOK {
		t.Fatalf("models = %d %s", recorder.Code, recorder.Body.String())
	}
	var payload struct {
		Data []struct {
			ID        string `json:"id"`
			Reasoning *struct {
				SupportedEfforts []string `json:"supported_efforts"`
			} `json:"reasoning"`
			Variants []struct {
				ID string `json:"id"`
			} `json:"variants"`
		} `json:"data"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatalf("coordinator contract: %v", err)
	}
	// One entry per role/profile even though the orchestrator's two choices name
	// the same profile at two providers.
	want := map[string]string{
		"orchestrator/deepseek-flash-max": "max",
		"implementer/bare-profile":        "",
	}
	efforts := map[string]string{}
	for _, entry := range payload.Data {
		expected, configured := want[entry.ID]
		if !configured {
			t.Fatalf("gateway advertised an unconfigured entry %q: %#v", entry.ID, payload.Data)
		}
		if expected == "" {
			// An effort-less profile is legitimate: it advertises no effort
			// metadata, and the coordinator accepts an effort-less selection.
			if entry.Reasoning != nil || len(entry.Variants) != 0 {
				t.Fatalf("effort-less entry %q advertised effort metadata: %#v", entry.ID, entry)
			}
			efforts[entry.ID] = ""
			continue
		}
		if entry.Reasoning == nil || len(entry.Reasoning.SupportedEfforts) != 1 {
			t.Fatalf("entry %q has no advertised effort: %#v", entry.ID, entry)
		}
		if len(entry.Variants) != 1 || entry.Variants[0].ID != entry.Reasoning.SupportedEfforts[0] {
			t.Fatalf("entry %q variants = %#v", entry.ID, entry.Variants)
		}
		efforts[entry.ID] = entry.Reasoning.SupportedEfforts[0]
	}
	if len(payload.Data) != len(want) || len(efforts) != len(want) {
		t.Fatalf("advertised %d entries: %#v", len(payload.Data), payload.Data)
	}
	for id, effort := range want {
		if efforts[id] != effort {
			t.Fatalf("%s effort = %q; want %q", id, efforts[id], effort)
		}
	}
}

func TestChatCompletionsStampsModelAndReturnsUpstreamBody(t *testing.T) {
	server, upstream, _ := newTestServer(t)
	body := `{"model":"orchestrator/deepseek-flash-max","messages":[{"role":"user","content":"review"}],"stream":false}`
	recorder := doRequest(server.Handler(), http.MethodPost, "/v1/chat/completions", testGatewayToken, body)
	if recorder.Code != http.StatusOK {
		t.Fatalf("completions = %d %s", recorder.Code, recorder.Body.String())
	}
	if !strings.Contains(recorder.Body.String(), "from-vercel") {
		t.Fatalf("body = %s", recorder.Body.String())
	}
	if recorder.Header().Get("X-ModelRouter-Provider") != "vercel" || recorder.Header().Get("X-ModelRouter-Attempts") != "1" {
		t.Fatalf("headers = %#v", recorder.Header())
	}
	last := upstream.last()
	if last.Model != "deepseek/deepseek-v4.1-flash-1017" {
		t.Fatalf("upstream model = %q; the gateway must stamp the profile's exact API id", last.Model)
	}
	reasoning, ok := last.Body["reasoning"].(map[string]any)
	if !ok || reasoning["effort"] != "max" {
		t.Fatalf("upstream body = %#v", last.Body)
	}
}

func TestChatCompletionsRefusesUnknownOrUnconfiguredModels(t *testing.T) {
	server, upstream, _ := newTestServer(t)
	for _, model := range []string{"orchestrator/unknown-profile", "unknown-role/deepseek-flash-max", "not-a-selector", "modelrouter/orchestrator/extra/parts"} {
		body := `{"model":"` + model + `","messages":[{"role":"user","content":"x"}]}`
		recorder := doRequest(server.Handler(), http.MethodPost, "/v1/chat/completions", testGatewayToken, body)
		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("model %q = %d %s", model, recorder.Code, recorder.Body.String())
		}
	}
	if upstream.count() != 0 {
		t.Fatal("an unconfigured model reached the provider")
	}
	// The provider-qualified selector OpenCode sends is accepted.
	body := `{"model":"modelrouter/orchestrator/deepseek-flash-max","messages":[{"role":"user","content":"x"}]}`
	if recorder := doRequest(server.Handler(), http.MethodPost, "/v1/chat/completions", testGatewayToken, body); recorder.Code != http.StatusOK {
		t.Fatalf("qualified selector = %d %s", recorder.Code, recorder.Body.String())
	}
	if recorder := doRequest(server.Handler(), http.MethodPost, "/v1/chat/completions", testGatewayToken, `{}`); recorder.Code != http.StatusBadRequest {
		t.Fatalf("missing model = %d", recorder.Code)
	}
	if recorder := doRequest(server.Handler(), http.MethodGet, "/v1/chat/completions", testGatewayToken, ""); recorder.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET completions = %d", recorder.Code)
	}
}

func TestChatCompletionsStreamsSSE(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	streaming := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(sseStream))
	}))
	defer streaming.Close()
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", streaming.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", streaming.URL, 1)
	router := NewRouter(mustParse(t, doc))
	server, err := NewServer(router.cfg, router, testGatewayToken)
	if err != nil {
		t.Fatal(err)
	}
	body := `{"model":"orchestrator/deepseek-flash-max","messages":[{"role":"user","content":"x"}],"stream":true}`
	recorder := doRequest(server.Handler(), http.MethodPost, "/v1/chat/completions", testGatewayToken, body)
	if recorder.Code != http.StatusOK {
		t.Fatalf("stream = %d %s", recorder.Code, recorder.Body.String())
	}
	if contentType := recorder.Header().Get("Content-Type"); contentType != "text/event-stream" {
		t.Fatalf("content type = %q", contentType)
	}
	streamed := recorder.Body.String()
	for _, want := range []string{"data: ", `"content":"hello"`, "data: [DONE]"} {
		if !strings.Contains(streamed, want) {
			t.Fatalf("streamed body missing %q:\n%s", want, streamed)
		}
	}
}

// TestChatCompletionsStreamTotalDeadlineIsAttributable proves the HTTP layer
// surfaces the total-call-deadline failure with a named code and the attempt
// metadata, rather than the generic internal_error fallback.
func TestChatCompletionsStreamTotalDeadlineIsAttributable(t *testing.T) {
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	var calls atomic.Int32
	dribble := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		if flusher != nil {
			flusher.Flush()
		}
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-ticker.C:
				if _, err := w.Write([]byte(": keep-alive\n\n")); err != nil {
					return
				}
				if flusher != nil {
					flusher.Flush()
				}
			}
		}
	}))
	defer dribble.Close()
	timeouts := DefaultTimeouts()
	timeouts.IdleChunk = time.Second
	timeouts.TotalCallDeadline = 80 * time.Millisecond
	doc := strings.Replace(testConfigJSON, "https://ai-gateway.vercel.sh/v1", dribble.URL, 1)
	doc = strings.Replace(doc, "https://openrouter.ai/api/v1", dribble.URL, 1)
	router := NewRouter(mustParse(t, doc), WithTimeouts(timeouts))
	server, err := NewServer(router.cfg, router, testGatewayToken)
	if err != nil {
		t.Fatal(err)
	}
	body := `{"model":"orchestrator/deepseek-flash-max","messages":[{"role":"user","content":"x"}],"stream":true}`
	recorder := doRequest(server.Handler(), http.MethodPost, "/v1/chat/completions", testGatewayToken, body)
	if recorder.Code != http.StatusGatewayTimeout {
		t.Fatalf("status = %d; want %d", recorder.Code, http.StatusGatewayTimeout)
	}
	if !strings.Contains(recorder.Body.String(), "total_call_deadline_exceeded") {
		t.Fatalf("body = %s", recorder.Body.String())
	}
	// SUPERSEDED nothing was committed to the caller, so both
	// configured profiles are attempted before the call is refused. The status,
	// the attributable deadline body and the last-failure header above are the
	// properties this test pins and they are unchanged.
	if recorder.Header().Get("X-ModelRouter-Attempts") != "2" {
		t.Fatalf("attempts header = %q; want 2 under #7875", recorder.Header().Get("X-ModelRouter-Attempts"))
	}
	if recorder.Header().Get("X-ModelRouter-Last-Failure") != FailureTimeout {
		t.Fatalf("last failure header = %q", recorder.Header().Get("X-ModelRouter-Last-Failure"))
	}
	if calls.Load() != 2 {
		t.Fatalf("provider calls = %d; want one per eligible profile (2) under #7875", calls.Load())
	}
}

func TestNewServerRefusesShortToken(t *testing.T) {
	fixture := newRouterFixture(t)
	if _, err := NewServer(fixture.cfg, fixture.router, "short"); err == nil || !strings.Contains(err.Error(), "at least 16 characters") {
		t.Fatalf("short token accepted: %v", err)
	}
	if _, err := NewServer(nil, fixture.router, testGatewayToken); err == nil {
		t.Fatal("nil config accepted")
	}
}
