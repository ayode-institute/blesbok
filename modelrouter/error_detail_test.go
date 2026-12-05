// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"
)

// seededReadBody fails every Read with the seeded error, which is how a
// transport failure is reproduced deterministically: a real reset or read
// timeout cannot be timed reliably from a test.
type seededReadBody struct{ err error }

func (b *seededReadBody) Read([]byte) (int, error) { return 0, b.err }
func (b *seededReadBody) Close() error             { return nil }

// seededReadTransport answers every upstream call from one of two seeded
// failure modes: a 200 whose BODY fails on read (errs), or no response at all
// (fail), which is how a dial/TLS/DNS fault surfaces. It records the hosts it
// was asked for so fallback (retry behaviour) can be asserted unchanged.
type seededReadTransport struct {
	mu   sync.Mutex
	errs map[string]error
	fail map[string]error
	seen []string
}

func (t *seededReadTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	t.mu.Lock()
	readErr, reads := t.errs[request.URL.Host]
	failErr, fails := t.fail[request.URL.Host]
	if reads || fails {
		t.seen = append(t.seen, request.URL.Host)
	}
	t.mu.Unlock()
	if fails {
		return nil, failErr
	}
	if !reads {
		return nil, fmt.Errorf("unexpected upstream host %q", request.URL.Host)
	}
	return &http.Response{
		Status: "200 OK", StatusCode: http.StatusOK,
		Header:        http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:          &seededReadBody{err: readErr},
		ContentLength: -1,
		Request:       request,
	}, nil
}

func (t *seededReadTransport) hostsTried() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]string(nil), t.seen...)
}

// seededReadTimeout is the shape net/http produces when the read deadline
// expires: `read tcp <local>-><remote>: i/o timeout`.
func seededReadTimeout() error {
	return &net.OpError{
		Op: "read", Net: "tcp",
		Source: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 51000},
		Addr:   &net.TCPAddr{IP: net.IPv4(203, 0, 113, 7), Port: 443},
		Err:    os.ErrDeadlineExceeded,
	}
}

// seededConnectionReset is the shape net/http produces when the peer sends an
// RST: `read tcp <local>-><remote>: connection reset by peer`.
func seededConnectionReset() error {
	return &net.OpError{
		Op: "read", Net: "tcp",
		Source: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 51001},
		Addr:   &net.TCPAddr{IP: net.IPv4(203, 0, 113, 9), Port: 443},
		Err:    syscall.ECONNRESET,
	}
}

// seededRouter builds a router whose two configured providers answer through
// the seeded transport, so an exhaustion carries one message per provider.
func seededRouter(t *testing.T, transport *seededReadTransport) *Router {
	t.Helper()
	t.Setenv("AI_GATEWAY_API_KEY", "vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "openrouter-key")
	return NewRouter(
		mustParse(t, testConfigJSON),
		WithHTTPClient(&http.Client{Transport: transport}),
		WithTimeouts(DefaultTimeouts()),
	)
}

// TestErrorRecordDistinguishesSeededTransportFailures is the earlier acceptance
// gate: an i/o timeout and a connection reset must produce DISTINGUISHABLE
// rows, on BOTH router entry paths, while the fallback stays exactly as it was.
// The CATEGORY follows the path: a streaming body that fails after 2xx headers is
// the response-established pre-content outcome, so
// it is named no_content_from_provider even when it delivered zero bytes; the
// non-streaming body read never enters that reader and keeps the network
// classification.
func TestErrorRecordDistinguishesSeededTransportFailures(t *testing.T) {
	paths := []struct {
		name     string
		run      func(router *Router) error
		category string
	}{
		{
			name: "streaming",
			run: func(router *Router) error {
				_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
				return err
			},
			category: FailureNoContentFromProvider,
		},
		{
			name: "non_streaming",
			run: func(router *Router) error {
				_, err := router.Execute(context.Background(), "orchestrator", map[string]json.RawMessage{
					"messages": json.RawMessage(`[{"role":"user","content":"review"}]`),
				})
				return err
			},
			category: FailureNetwork,
		},
	}
	for _, path := range paths {
		t.Run(path.name, func(t *testing.T) {
			transport := &seededReadTransport{errs: map[string]error{
				"ai-gateway.vercel.sh": seededReadTimeout(),
				"openrouter.ai":        seededConnectionReset(),
			}}
			router := seededRouter(t, transport)

			err := path.run(router)
			if err == nil {
				t.Fatal("both providers failed; the call must be refused")
			}
			var exhausted *ExhaustedError
			if !errors.As(err, &exhausted) {
				t.Fatalf("error is not *ExhaustedError: %T", err)
			}
			// Retry behaviour must be untouched: both providers were tried, in
			// configured order, before the call was refused.
			if got := transport.hostsTried(); len(got) != 2 || got[0] != "ai-gateway.vercel.sh" || got[1] != "openrouter.ai" {
				t.Fatalf("hosts tried = %v; want both providers with the fallback intact", got)
			}
			if len(exhausted.Attempted) != 2 {
				t.Fatalf("attempts = %d; want 2", len(exhausted.Attempted))
			}
			for _, attempt := range exhausted.Attempted {
				if attempt.Category != path.category {
					t.Fatalf("category = %q; want %q", attempt.Category, path.category)
				}
			}

			record := BuildErrorRecord(err, "join-key", http.StatusBadGateway, time.Second, nil)
			if record.Category != path.category || record.Status != http.StatusBadGateway {
				t.Fatalf("record category=%q status=%d; want %q/502", record.Category, record.Status, path.category)
			}
			if record.Attempts != 2 || len(record.Providers) != 2 {
				t.Fatalf("attempts=%d providers=%v; want both providers named", record.Attempts, record.Providers)
			}
			if len(record.AttemptMessages) != 2 {
				t.Fatalf("attempt messages = %v; want one per ATTEMPTED provider, not only the last", record.AttemptMessages)
			}
			if !strings.Contains(record.AttemptMessages[0], "i/o timeout") {
				t.Fatalf("first attempt message = %q; want it to identify the read timeout", record.AttemptMessages[0])
			}
			if !strings.Contains(record.AttemptMessages[1], "connection reset by peer") {
				t.Fatalf("second attempt message = %q; want it to identify the connection reset", record.AttemptMessages[1])
			}
			if record.AttemptMessages[0] == record.AttemptMessages[1] {
				t.Fatal("the timeout row and the reset row are indistinguishable")
			}

			// A record is only useful if the detail survives serialisation, so
			// assert on the ROWS written to disk, not just the struct: one row
			// for a timeout-only exhaustion and one for a reset-only one.
			dir := t.TempDir()
			recorder := &PayloadRecorder{Dir: dir}
			timeoutOnly := &ExhaustedError{Agent: "orchestrator", Attempted: []AttemptError{{
				Provider: "vercel", Category: FailureNetwork, Message: "upstream stream read failed: " + seededReadTimeout().Error(),
			}}}
			resetOnly := &ExhaustedError{Agent: "orchestrator", Attempted: []AttemptError{{
				Provider: "openrouter", Category: FailureNetwork, Message: "upstream stream read failed: " + seededConnectionReset().Error(),
			}}}
			recorder.AppendErrorRecord(BuildErrorRecord(timeoutOnly, "timeout-row", http.StatusBadGateway, time.Second, nil))
			recorder.AppendErrorRecord(BuildErrorRecord(resetOnly, "reset-row", http.StatusBadGateway, time.Second, nil))

			data, readErr := os.ReadFile(filepath.Join(dir, "errors.jsonl"))
			if readErr != nil {
				t.Fatalf("errors.jsonl missing: %v", readErr)
			}
			lines := strings.Split(strings.TrimSpace(string(data)), "\n")
			if len(lines) != 2 {
				t.Fatalf("records = %d; want 2", len(lines))
			}
			var timeoutRow, resetRow ErrorRecord
			if err := json.Unmarshal([]byte(lines[0]), &timeoutRow); err != nil {
				t.Fatalf("timeout row is not valid JSON: %v", err)
			}
			if err := json.Unmarshal([]byte(lines[1]), &resetRow); err != nil {
				t.Fatalf("reset row is not valid JSON: %v", err)
			}
			timeoutText := strings.Join(timeoutRow.AttemptMessages, " ")
			resetText := strings.Join(resetRow.AttemptMessages, " ")
			if timeoutText == "" || resetText == "" {
				t.Fatalf("serialised rows dropped the message: timeout=%v reset=%v", timeoutRow.AttemptMessages, resetRow.AttemptMessages)
			}
			if timeoutText == resetText {
				t.Fatal("serialised timeout and reset rows cannot be told apart")
			}
			if !strings.Contains(timeoutText, "i/o timeout") {
				t.Fatalf("timeout row does not identify a timeout: %v", timeoutRow.AttemptMessages)
			}
			if !strings.Contains(resetText, "connection reset") {
				t.Fatalf("reset row does not identify a reset: %v", resetRow.AttemptMessages)
			}
			if timeoutRow.Category != FailureNetwork || resetRow.Category != FailureNetwork {
				t.Fatalf("categories = %q/%q; want the unchanged network classification", timeoutRow.Category, resetRow.Category)
			}
		})
	}
}

// TestErrorRecordIdentifiesTransportEstablishmentFailure covers the third
// discarded error site: a connection that never produced a response. A DNS
// fault and a TLS/dial fault are the cases the issue calls out as being
// misattributed to the provider, so the row must name them.
func TestErrorRecordIdentifiesTransportEstablishmentFailure(t *testing.T) {
	transport := &seededReadTransport{fail: map[string]error{
		"ai-gateway.vercel.sh": &net.DNSError{Err: "no such host", Name: "ai-gateway.vercel.sh", IsNotFound: true},
		"openrouter.ai":        &net.OpError{Op: "dial", Net: "tcp", Addr: &net.TCPAddr{IP: net.IPv4(203, 0, 113, 7), Port: 443}, Err: os.ErrDeadlineExceeded},
	}}
	router := seededRouter(t, transport)

	_, err := router.ExecuteStream(context.Background(), "orchestrator", streamBody(), nil, &syncBuffer{}, nil)
	if err == nil {
		t.Fatal("both providers failed; the call must be refused")
	}
	record := BuildErrorRecord(err, "join-key", http.StatusBadGateway, time.Second, nil)
	if len(record.AttemptMessages) != 2 {
		t.Fatalf("attempt messages = %v; want one per provider", record.AttemptMessages)
	}
	if !strings.Contains(record.AttemptMessages[0], "no such host") {
		t.Fatalf("first message = %q; want the DNS fault identified", record.AttemptMessages[0])
	}
	if !strings.Contains(record.AttemptMessages[1], "i/o timeout") {
		t.Fatalf("second message = %q; want the dial timeout identified", record.AttemptMessages[1])
	}
}

// TestGatewayErrorRowCarriesTransportDetailWithoutHeaderContent is the
// end-to-end half: the row the GATEWAY writes must carry the detail and must
// not carry the caller's Authorization header.
func TestGatewayErrorRowCarriesTransportDetailWithoutHeaderContent(t *testing.T) {
	const token = "test-token-0123456789abcdef"
	transport := &seededReadTransport{errs: map[string]error{
		"ai-gateway.vercel.sh": seededReadTimeout(),
		"openrouter.ai":        seededConnectionReset(),
	}}
	cfg := mustParse(t, testConfigJSON)
	router := seededRouter(t, transport)
	server, err := NewServer(cfg, router, token)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	dir := t.TempDir()
	server.SetTrace(&PayloadRecorder{Dir: dir})
	gateway := httptest.NewServer(server.Handler())
	t.Cleanup(gateway.Close)

	body, _ := json.Marshal(map[string]any{
		"model":    "orchestrator/deepseek-flash-max",
		"stream":   true,
		"messages": []map[string]any{{"role": "user", "content": "hi"}},
	})
	request, _ := http.NewRequest(http.MethodPost, gateway.URL+"/v1/chat/completions", bytes.NewReader(body))
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d; want the unchanged 502 all_providers_failed", response.StatusCode)
	}

	path := filepath.Join(dir, "errors.jsonl")
	var raw []byte
	var record ErrorRecord
	for attempt := 0; attempt < 200; attempt++ {
		// Poll until a COMPLETE, parseable row exists: the handler flushes the
		// response before recording, so reading on the first successful open can
		// observe a file that is still empty.
		raw, _ = os.ReadFile(path)
		if len(bytes.TrimSpace(raw)) > 0 {
			if err := json.Unmarshal(bytes.TrimSpace(raw), &record); err == nil && record.RequestID != "" {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if record.RequestID == "" {
		t.Fatalf("the gateway wrote no parseable error row (dir listing: %v)", listDir(t, dir))
	}
	if strings.Contains(string(raw), token) {
		t.Fatal("the caller's bearer token reached errors.jsonl")
	}
	if record.Category != FailureNoContentFromProvider || record.Status != http.StatusBadGateway {
		// The stream was established (200 headers) and then its body failed, so
		// the row names the pre-content provider outcome while the attempt
		// messages below still carry the transport detail (review
		// 3171 H1).
		t.Fatalf("row category=%q status=%d; want no_content_from_provider/502", record.Category, record.Status)
	}
	joined := strings.Join(record.AttemptMessages, " ")
	if !strings.Contains(joined, "i/o timeout") || !strings.Contains(joined, "connection reset by peer") {
		t.Fatalf("row lost the transport detail for one or both attempts: %v", record.AttemptMessages)
	}
}

func listDir(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

// TestErrorRecordKeepsEveryAttemptMessage pins the shape of the field: one
// entry per attempted provider, index-aligned with providers_tried, so a
// two-provider exhaustion attributes each message to its own provider.
func TestErrorRecordKeepsEveryAttemptMessage(t *testing.T) {
	exhausted := &ExhaustedError{
		Agent: "change-reviewer",
		Attempted: []AttemptError{
			{Provider: "vercel", Category: FailureNetwork, Message: "upstream stream read failed: i/o timeout"},
			{Provider: "openrouter", Category: FailureNetwork, Message: "upstream stream read failed: connection reset by peer"},
		},
	}
	record := BuildErrorRecord(exhausted, "join-key", http.StatusBadGateway, time.Second, nil)

	if len(record.Providers) != len(record.AttemptMessages) {
		t.Fatalf("providers=%v messages=%v; the lists must be index-aligned", record.Providers, record.AttemptMessages)
	}
	if record.AttemptMessages[0] != "upstream stream read failed: i/o timeout" ||
		record.AttemptMessages[1] != "upstream stream read failed: connection reset by peer" {
		t.Fatalf("messages = %v; want both attempts' own text preserved", record.AttemptMessages)
	}
}

// TestErrorRecordClassificationUnchangedByMessage is requirement 3: the
// message is additive evidence and must not move category, status or any field
// the retry path reads.
func TestErrorRecordClassificationUnchangedByMessage(t *testing.T) {
	withMessages := &ExhaustedError{Agent: "orchestrator", Attempted: []AttemptError{
		{Provider: "vercel", Category: FailureNetwork, Status: 200, Message: "upstream stream read failed: i/o timeout"},
		{Provider: "openrouter", Category: FailureNetwork, Status: 200, Message: "upstream stream read failed: connection reset by peer"},
	}}
	withoutMessages := &ExhaustedError{Agent: "orchestrator", Attempted: []AttemptError{
		{Provider: "vercel", Category: FailureNetwork, Status: 200},
		{Provider: "openrouter", Category: FailureNetwork, Status: 200},
	}}
	stats := &StreamStats{ContentDeltas: 0, Terminal: "none", FinishReason: "length"}

	withOne := BuildErrorRecord(withMessages, "a", http.StatusBadGateway, 3*time.Second, stats)
	withoutOne := BuildErrorRecord(withoutMessages, "a", http.StatusBadGateway, 3*time.Second, stats)
	if withOne.Category != withoutOne.Category ||
		withOne.Status != withoutOne.Status ||
		withOne.Attempts != withoutOne.Attempts ||
		withOne.Agent != withoutOne.Agent ||
		withOne.ContentDelta != withoutOne.ContentDelta ||
		withOne.Terminal != withoutOne.Terminal ||
		withOne.FinishReason != withoutOne.FinishReason ||
		withOne.Elapsed != withoutOne.Elapsed ||
		strings.Join(withOne.Providers, ",") != strings.Join(withoutOne.Providers, ",") {
		t.Fatalf("the message changed the classification:\n with=%+v\nwithout=%+v", withOne, withoutOne)
	}
	if withoutOne.AttemptMessages != nil {
		t.Fatalf("attempt messages = %v; want the field omitted when no attempt has one", withoutOne.AttemptMessages)
	}

	// The single-attempt and partial-stream shapes carry their one message too.
	single := BuildErrorRecord(&AttemptError{Provider: "vercel", Profile: "orchestrator", Category: FailureNetwork, Message: "read tcp 127.0.0.1:1->2.3.4.5:443: i/o timeout"}, "b", http.StatusBadGateway, time.Second, nil)
	if len(single.AttemptMessages) != 1 || !strings.Contains(single.AttemptMessages[0], "i/o timeout") {
		t.Fatalf("single attempt message = %v", single.AttemptMessages)
	}
	if single.Category != FailureNetwork {
		t.Fatalf("single attempt category = %q; want network", single.Category)
	}
	partial := BuildErrorRecord(&PartialStreamError{Attempt: AttemptError{Provider: "openrouter", Category: FailurePartial, Message: "upstream stream read failed: connection reset by peer"}, Written: 10}, "c", http.StatusBadGateway, time.Second, nil)
	if len(partial.AttemptMessages) != 1 || !strings.Contains(partial.AttemptMessages[0], "connection reset by peer") {
		t.Fatalf("partial stream message = %v", partial.AttemptMessages)
	}
	if partial.Category != FailurePartial {
		t.Fatalf("partial stream category = %q; want %q", partial.Category, FailurePartial)
	}
}

// TestErrorRecordAttemptMessageIsRedacted is the redaction gate: credential,
// header and payload-shaped content must not survive, while the diagnostic that
// makes the row useful must.
func TestErrorRecordAttemptMessageIsRedacted(t *testing.T) {
	message := "upstream stream read failed: read tcp 127.0.0.1:51000->203.0.113.7:443: i/o timeout" +
		" (request header authorization: " + fixtureBearer +
		", x-api-key: " + fixtureOpenAIStyle + ")" +
		` body echo {"content":"review this turn"}`
	record := BuildErrorRecord(&AttemptError{Provider: "vercel", Category: FailureNetwork, Message: message}, "req", http.StatusBadGateway, time.Second, nil)
	if len(record.AttemptMessages) != 1 {
		t.Fatalf("attempt messages = %v", record.AttemptMessages)
	}
	got := record.AttemptMessages[0]

	if !strings.Contains(got, "i/o timeout") {
		t.Fatalf("redaction erased the diagnostic: %q", got)
	}
	for _, secret := range []string{fixtureOpenAIStyle, fixtureBearer, "Bearer ", "sk-live-"} {
		if strings.Contains(got, secret) {
			t.Fatalf("credential material %q survived redaction: %q", secret, got)
		}
	}
	if !strings.Contains(got, "[REDACTED:") {
		t.Fatalf("no redaction marker in %q; the redactor was not exercised", got)
	}
}

// TestErrorRecordAttemptMessageFailsClosed keeps the payload recorder's
// contract on the message field: when the redactor cannot vouch for the text,
// a marker carrying only size and digest is recorded, never the text.
func TestErrorRecordAttemptMessageFailsClosed(t *testing.T) {
	original := redactHook
	redactHook = func([]byte) ([]byte, int, error) { return nil, 0, os.ErrInvalid }
	defer func() { redactHook = original }()

	record := BuildErrorRecord(&AttemptError{
		Provider: "vercel", Category: FailureNetwork,
		Message: "i/o timeout: key " + fixtureOpenAIStyle,
	}, "req", http.StatusBadGateway, time.Second, nil)
	if len(record.AttemptMessages) != 1 {
		t.Fatalf("attempt messages = %v", record.AttemptMessages)
	}
	got := record.AttemptMessages[0]
	if strings.Contains(got, fixtureOpenAIStyle) {
		t.Fatalf("the raw message was recorded despite the redaction failure: %q", got)
	}
	if !strings.Contains(got, "redaction-failed") || !strings.Contains(got, "sha256=") {
		t.Fatalf("marker = %q; want a fail-closed marker carrying size and digest", got)
	}
}

// TestErrorRecordAttemptMessageIsBounded is requirement 4: a truncated message
// is acceptable, a truncated silence is not — the bound must be visible.
func TestErrorRecordAttemptMessageIsBounded(t *testing.T) {
	cases := []struct {
		name    string
		message string
	}{
		{name: "above_field_bound", message: strings.Repeat("i/o timeout detail ", 400)},
		{name: "above_redaction_bound", message: strings.Repeat("connection reset by peer ", 2000)},
		// A multi-byte rune at the cut point must not produce invalid UTF-8.
		{name: "multibyte_runes", message: strings.Repeat("é", 4000)},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			record := BuildErrorRecord(&AttemptError{
				Provider: "vercel", Category: FailureNetwork, Message: testCase.message,
			}, "req", http.StatusBadGateway, time.Second, nil)
			if len(record.AttemptMessages) != 1 {
				t.Fatalf("attempt messages = %v", record.AttemptMessages)
			}
			got := record.AttemptMessages[0]
			if len(got) > FailureDetailLimit {
				t.Fatalf("message = %d bytes; the bound is %d", len(got), FailureDetailLimit)
			}
			if !strings.Contains(got, "[truncated,") {
				t.Fatalf("message = %q; a bounded message must say it was truncated", got)
			}
			if !utf8.ValidString(got) {
				t.Fatalf("truncation produced invalid UTF-8: %q", got)
			}
			if !strings.HasPrefix(got, strings.TrimSpace(testCase.message)[:16]) {
				t.Fatalf("message = %q; the retained head is not the start of the original", got)
			}
		})
	}
}

// TestErrorRecordAttemptMessageRedactsBeforeTruncating pins the ORDER of the
// two transformations, which is the whole privacy contract: any cap applied to
// the raw text first can split a credential at the cut point, leaving a
// fragment no pattern recognises and therefore records in clear. So the
// redactor must be handed the ENTIRE message, and only its output may be
// shortened.
//
// The message sits below FailureDetailScanLimit, so it IS redacted, and it is
// redacted whole. Text above that limit is not redacted from a shortened copy
// either — it is omitted entirely, with its size and digest
// (TestErrorRecordAttemptMessageOmitsAboveScanLimit). Between the two tests
// every message takes exactly one of the two paths, and truncated text never
// reaches the redactor on either.
func TestErrorRecordAttemptMessageRedactsBeforeTruncating(t *testing.T) {
	// A credential straddling the point where a raw cap used to sit: the
	// secret's prefix falls inside the cut, its tail outside it.
	message := strings.Repeat("x", 8<<10-8) + fixtureOpenAIStyle + strings.Repeat("y", 64)

	var scanned string
	original := redactHook
	redactHook = func(data []byte) ([]byte, int, error) {
		scanned = string(data)
		return data, 0, nil
	}
	defer func() { redactHook = original }()

	if got := recordedFailureDetail(message); got == "" {
		t.Fatalf("recordedFailureDetail returned nothing for a %d-byte message", len(message))
	}
	if scanned != message {
		t.Fatalf("redactor saw %d of %d bytes; the raw text was truncated BEFORE redaction, which can split a credential", len(scanned), len(message))
	}
}

// TestErrorRecordAttemptMessageOmitsAboveScanLimit is the SAFE OVER-LIMIT PATH
// : redacting a pathological upstream error whole makes the
// redactor's work scale with whatever the provider sent, so a message above
// FailureDetailScanLimit must never be handed to it. It must also never be
// truncated and THEN redacted, which is the previous round's split-credential
// defect. The only path that is both bounded and leak-free is omission in the
// payload recorder's own size-and-digest shape.
func TestErrorRecordAttemptMessageOmitsAboveScanLimit(t *testing.T) {
	// A secret inside the text, and a second one straddling the scan limit
	// itself: neither may survive, and no part of the text may be retained.
	message := strings.Repeat("x", FailureDetailScanLimit-8) + fixtureOpenAIStyle +
		strings.Repeat("y", 4<<10) + " i/o timeout " + fixtureBearer +
		strings.Repeat("z", 2<<10)

	var scans, scannedBytes int
	original := redactHook
	redactHook = func(data []byte) ([]byte, int, error) {
		scans++
		scannedBytes = len(data)
		return data, 0, nil
	}
	defer func() { redactHook = original }()

	got := recordedFailureDetail(message)
	if scans != 0 {
		t.Fatalf("the redactor was called %d time(s) with %d bytes for a %d-byte message; the over-limit path must bound the redactor's work, not only its output", scans, scannedBytes, len(message))
	}
	if !strings.Contains(got, "message-omitted") {
		t.Fatalf("marker = %q; want the over-limit path to say the message was omitted", got)
	}
	if !strings.Contains(got, fmt.Sprintf("bytes=%d", len(message))) {
		t.Fatalf("marker = %q; want the full original size (%d bytes) so the row still identifies the failure", got, len(message))
	}
	if !strings.Contains(got, "sha256="+digestShort(message)) {
		t.Fatalf("marker = %q; want the digest of the original message", got)
	}
	for _, leaked := range []string{fixtureOpenAIStyle, fixtureBearer, "i/o timeout", "xxxx", "yyyy"} {
		if strings.Contains(got, leaked) {
			t.Fatalf("the over-limit path retained %q in %q; an omitted message must carry no text at all", leaked, got)
		}
	}
	if len(got) > FailureDetailLimit {
		t.Fatalf("marker = %d bytes; it must honour the %d-byte field bound", len(got), FailureDetailLimit)
	}

	// The same path through the record itself, so the field shape is pinned
	// and not only the helper: one provider, one message, no raw content.
	record := BuildErrorRecord(&AttemptError{
		Provider: "vercel", Category: FailureNetwork, Message: message,
	}, "req", http.StatusBadGateway, time.Second, nil)
	if len(record.AttemptMessages) != 1 || len(record.Providers) != 1 {
		t.Fatalf("record = %+v; want one provider with one index-aligned message", record)
	}
	if record.Category != FailureNetwork {
		t.Fatalf("category = %q; the over-limit path must not change classification", record.Category)
	}
	if strings.Contains(record.AttemptMessages[0], fixtureOpenAIStyle) || !strings.Contains(record.AttemptMessages[0], "message-omitted") {
		t.Fatalf("recorded message = %q; want the omission marker and no text", record.AttemptMessages[0])
	}
}

// TestErrorRecordAttemptMessageScanLimitIsExact pins where the boundary sits,
// so the two paths cannot silently drift into each other: a detail of exactly
// FailureDetailScanLimit bytes is still redacted whole, and one byte more is
// omitted rather than truncated.
func TestErrorRecordAttemptMessageScanLimitIsExact(t *testing.T) {
	atLimit := strings.Repeat("a", FailureDetailScanLimit)
	aboveLimit := atLimit + "b"

	var scans int
	var scannedBytes int
	original := redactHook
	redactHook = func(data []byte) ([]byte, int, error) {
		scans++
		scannedBytes = len(data)
		return data, 0, nil
	}
	defer func() { redactHook = original }()

	got := recordedFailureDetail(atLimit)
	if scans != 1 || scannedBytes != len(atLimit) {
		t.Fatalf("at the limit the redactor was called %d time(s) with %d of %d bytes; want the whole message redacted", scans, scannedBytes, len(atLimit))
	}
	if !strings.Contains(got, "[truncated,") || !strings.HasPrefix(got, "aaaa") {
		t.Fatalf("message = %q; a message at the limit is redacted and then visibly truncated", got)
	}

	scans, scannedBytes = 0, 0
	got = recordedFailureDetail(aboveLimit)
	if scans != 0 {
		t.Fatalf("above the limit the redactor was called with %d bytes; want no redaction at all", scannedBytes)
	}
	if !strings.Contains(got, "message-omitted") || !strings.Contains(got, fmt.Sprintf("bytes=%d", len(aboveLimit))) {
		t.Fatalf("message = %q; one byte over the limit must be omitted, not truncated", got)
	}
}
