// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

import (
	"bufio"
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/ayode-institute/blesbok/durableroot"
	"github.com/ayode-institute/blesbok/modelrouter"
	"github.com/ayode-institute/blesbok/runstore"
)

type secretFilter struct {
	mu     sync.Mutex
	values []string
}

func (f *secretFilter) add(value string) {
	if value == "" {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, v := range f.values {
		if v == value {
			return
		}
	}
	f.values = append(f.values, value)
	sort.Slice(f.values, func(i, j int) bool { return len(f.values[i]) > len(f.values[j]) })
}
func (f *secretFilter) clean(data []byte) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	// Redact JSON escaped forms as well as literal known credential values.
	for _, value := range f.values {
		encoded, _ := json.Marshal(value)
		if len(encoded) > 2 {
			data = bytes.ReplaceAll(data, encoded[1:len(encoded)-1], []byte("[REDACTED]"))
		}
		data = bytes.ReplaceAll(data, []byte(value), []byte("[REDACTED]"))
	}
	return modelrouter.Redact(data)
}
func safeHeaders(h http.Header, filter *secretFilter) []map[string]any {
	rows := make([]map[string]any, 0, len(h))
	for k, values := range h {
		lower := strings.ToLower(k)
		sensitive := false
		for _, word := range []string{"authorization", "cookie", "token", "key", "secret", "credential"} {
			if strings.Contains(lower, word) {
				sensitive = true
			}
		}
		if sensitive {
			for _, v := range values {
				filter.add(v)
				if fields := strings.Fields(v); len(fields) == 2 {
					filter.add(fields[1])
				}
			}
			values = []string{"[REDACTED]"}
		}
		rows = append(rows, map[string]any{"name": k, "values": values})
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i]["name"].(string) < rows[j]["name"].(string) })
	return rows
}

type runAudit struct {
	store  *runstore.Store
	filter *secretFilter
	token  string
	role   string
	// observeRequest is the agent log's read of an authenticated provider
	// request's headers (the native session id). It is nil when agent-log mode
	// is off, so the audit path stays exactly as it was.
	observeRequest func(http.Header, []byte)
	// mount is the RESOLVED Sassaby mount root this run projects under. It is
	// recorded once here so every later consumer (the agent log included) addresses
	// the same tree the projections do, instead of resolving it a second time.
	mount            string
	projectionNotice sync.Once
}

func openAudit(options serveOptions, token string) (*runAudit, error) {
	root := options.stateRoot
	if root == "" {
		resolved := durableroot.Resolve(os.Getenv)
		if !resolved.Resolved() {
			return nil, fmt.Errorf("state root: %s", resolved.Refusal)
		}
		root = resolved.Path
	}
	if refusal := durableroot.Validate(root); refusal != "" {
		return nil, fmt.Errorf("state root refused: %s", refusal)
	}
	filter := &secretFilter{}
	filter.add(token)
	for _, p := range options.config.Providers {
		filter.add(os.Getenv(p.APIKeyEnv))
	}
	for _, name := range strings.Split(options.redactEnv, ",") {
		if name = strings.TrimSpace(name); name != "" {
			filter.add(os.Getenv(name))
		}
	}
	mount := options.sassabyRoot
	if mount == "" {
		mount = filepath.Join(root, "sassaby")
	}
	source, err := os.ReadFile(options.instructions)
	if err != nil {
		return nil, err
	}
	var declared runstore.Instructions
	if err = json.Unmarshal(source, &declared); err != nil {
		return nil, err
	}
	if _, ok := options.config.Agents[declared.Role]; !ok {
		return nil, fmt.Errorf("instruction role %q is not configured in agents.json", declared.Role)
	}
	store, err := runstore.New(root, declared.Role, filter.clean, runstore.SassabyProjector(mount))
	if err != nil {
		return nil, err
	}
	if options.recordSink != "" {
		emit, sinkErr := runstore.SinkEventEmitter(runstore.SinkConfig{
			Endpoint: options.recordSink, TokenEnv: options.recordSinkToken})
		if sinkErr != nil {
			store.Close()
			return nil, sinkErr
		}
		store.SetEventSink(emit)
	}
	fail := func(e error) (*runAudit, error) { store.Close(); return nil, e }
	instructions, err := store.Snapshot(options.instructions)
	if err != nil {
		return fail(fmt.Errorf("instructions: %w", err))
	}
	if instructions.Role != declared.Role {
		return fail(fmt.Errorf("instruction role changed during initialization"))
	}
	config, err := filter.clean(options.config.Raw())
	if err != nil {
		return fail(err)
	}
	if err = runstore.SyncWrite(filepath.Join(store.Dir, "config.json"), config); err != nil {
		return fail(err)
	}
	process, err := modelrouter.ReadProducerIdentity("/proc", os.Getpid())
	if err != nil {
		return fail(fmt.Errorf("run process identity: %w", err))
	}
	manifest := map[string]any{"pid": process.PID, "ticksSinceBoot": process.StartTicks, "bootId": process.BootID, "version": 1, "router": store.Router, "run": store.Run, "role": instructions.Role, "started_at": time.Now().UTC().Format(time.RFC3339Nano), "build": gatewayBuildIdentity(), "config_sha256": options.config.Digest(), "instructions": "instructions/manifest.json", "sassaby_root": mount}
	encoded, _ := json.MarshalIndent(manifest, "", "  ")
	if err = runstore.SyncWrite(filepath.Join(store.Dir, "manifest.json"), encoded); err != nil {
		return fail(err)
	}
	if err = store.Record("manifest", manifest); err != nil {
		return fail(err)
	}
	if err = store.Record("events", map[string]any{"kind": "initialized"}); err != nil {
		return fail(err)
	}
	audit := &runAudit{store: store, filter: filter, token: token, role: instructions.Role, mount: mount}
	audit.warnProjection()
	return audit, nil
}
func (a *runAudit) warnProjection() {
	if e := a.store.ProjectionError(); e != nil {
		a.projectionNotice.Do(func() {
			fmt.Fprintln(os.Stderr, "blesbok: Sassaby projection pending; replay this run after restoring the mount:", e)
		})
	}
}
func (a *runAudit) record(collection string, value any) {
	if e := a.store.Record(collection, value); e != nil {
		fmt.Fprintln(os.Stderr, "blesbok: persistence failure:", e)
	}
	a.warnProjection()
}
func (a *runAudit) payload(id, suffix string, data []byte) modelrouter.PayloadRef {
	ref, e := a.store.Payload(data)
	if e != nil {
		return modelrouter.PayloadRef{RedactFail: true}
	}
	a.record("payloads", map[string]any{"req_id": id, "kind": suffix, "payload": ref})
	ranges := make([]modelrouter.PayloadRange, len(ref.Ranges))
	for i, r := range ref.Ranges {
		ranges[i] = modelrouter.PayloadRange{File: r.File, Offset: r.Offset, Bytes: r.Bytes, SHA256: r.SHA256}
	}
	return modelrouter.PayloadRef{Version: 2, Ranges: ranges, Bytes: ref.Bytes, SHA256: ref.SHA256, Redactions: boolInt(ref.Redacted)}
}
func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}
func (a *runAudit) logf(format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	clean, err := a.filter.clean([]byte(line))
	if err != nil {
		a.store.Fail(err)
		return
	}
	fmt.Fprintln(os.Stderr, string(clean))
	a.record("events", map[string]any{"kind": "console", "message": string(clean)})
	// Journal is authoritative; this readable file is a convenience copy.
	path := filepath.Join(a.store.Dir, "console.log")
	f, e := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if e == nil {
		_, e = f.Write(append(clean, '\n'))
		if e == nil {
			e = f.Sync()
		}
		ce := f.Close()
		if e == nil {
			e = ce
		}
	}
	if e != nil {
		a.store.Fail(e)
	}
}

// handler observes every HTTP request, including errors before routing. The run
// event endpoint is authenticated and acknowledges only durable journal writes.
func (a *runAudit) handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if a.store.Err() != nil {
			http.Error(w, "durable logging unavailable", http.StatusServiceUnavailable)
			return
		}
		id := modelrouter.NewRequestID()
		r = r.WithContext(modelrouter.WithRequestID(r.Context(), id))
		headers := safeHeaders(r.Header, a.filter)
		a.record("requests", map[string]any{"kind": "received", "req_id": id, "method": r.Method, "url": r.URL.String(), "protocol": r.Proto, "remote": r.RemoteAddr, "host": r.Host, "headers": headers})
		// Rejected callers cannot force unbounded reads or durable payload writes.
		if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") || subtle.ConstantTimeCompare([]byte(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")), []byte(a.token)) != 1 {
			a.record("requests", map[string]any{"kind": "rejected", "req_id": id, "status": 401, "body_captured": false})
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/v1/chat/completions" {
			correlation, err := modelrouter.ReviewCorrelationFromHeader(r.Header)
			if err != nil {
				a.record("requests", map[string]any{"kind": "rejected", "req_id": id, "status": 400, "body_captured": false, "reason": "invalid-correlation"})
				http.Error(w, "review correlation is invalid", http.StatusBadRequest)
				return
			}
			ctx, err := modelrouter.WithReviewCorrelation(r.Context(), correlation)
			if err != nil {
				http.Error(w, "review correlation is invalid", http.StatusBadRequest)
				return
			}
			r = r.WithContext(ctx)
			a.record("requests", map[string]any{"kind": "correlated", "req_id": id, "correlation": correlation})
			if a.store.Err() != nil {
				http.Error(w, "durable logging unavailable", http.StatusServiceUnavailable)
				return
			}
		}
		const maxRequestBytes = 16 << 20
		controller := http.NewResponseController(w)
		_ = controller.SetReadDeadline(time.Now().Add(30 * time.Second))
		defer controller.SetReadDeadline(time.Time{})
		body, readErr := io.ReadAll(io.LimitReader(r.Body, maxRequestBytes+1))
		r.Body.Close()
		if len(body) > maxRequestBytes {
			a.record("requests", map[string]any{"kind": "rejected", "req_id": id, "status": 413, "body_captured": false, "reason": "body_limit"})
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return
		}
		a.payload(id, "incoming", body)
		if a.observeRequest != nil && r.URL.Path == "/v1/chat/completions" {
			a.observeRequest(r.Header, body)
		}
		if readErr != nil {
			a.record("errors", map[string]any{"req_id": id, "kind": "request_read", "error": readErr.Error()})
		}
		if a.store.Err() != nil {
			http.Error(w, "durable logging unavailable", 503)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		writer := &auditWriter{ResponseWriter: w, audit: a, id: id}
		started := time.Now()
		defer func() {
			a.record("requests", map[string]any{"kind": "completed", "req_id": id, "status": writer.status, "bytes_written": writer.written, "elapsed": time.Since(started).String(), "headers": safeHeaders(w.Header(), a.filter)})
		}()
		if readErr != nil {
			http.Error(writer, "request body read failed", 400)
			return
		}
		if r.URL.Path == "/v1/run/events" {
			if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") || subtle.ConstantTimeCompare([]byte(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")), []byte(a.token)) != 1 {
				http.Error(writer, "unauthorized", 401)
				return
			}
			if r.Method != http.MethodPost {
				http.Error(writer, "POST required", 405)
				return
			}
			var event struct {
				Version   int             `json:"version"`
				ID        string          `json:"event_id"`
				Kind      string          `json:"kind"`
				RequestID string          `json:"request_id,omitempty"`
				Data      json.RawMessage `json:"data"`
			}
			dec := json.NewDecoder(bytes.NewReader(body))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&event); err != nil || event.Version != 1 || event.ID == "" || event.Kind == "" || !json.Valid(event.Data) {
				http.Error(writer, "expected version 1, event_id, kind and data", 400)
				return
			}
			if err := dec.Decode(new(any)); err != io.EOF {
				http.Error(writer, "one event per request", 400)
				return
			}
			// External object keys may not satisfy Sassaby's grammar. Preserve their
			// complete redacted JSON as a string; no keys or values are dropped.
			clean, e := a.filter.clean(event.Data)
			if e != nil {
				a.store.Fail(e)
				http.Error(writer, "redaction failed", 503)
				return
			}
			e = a.store.Record("events", map[string]any{"kind": event.Kind, "event_id": event.ID, "request_id": event.RequestID, "data_json": string(clean)})
			if e != nil {
				http.Error(writer, "persistence failed", 503)
				return
			}
			writer.Header().Set("Content-Type", "application/json")
			writer.WriteHeader(202)
			fmt.Fprintf(writer, `{"router":%q,"run":%q,"event_id":%q}`, a.store.Router, a.store.Run, event.ID)
			return
		}
		next.ServeHTTP(writer, r)
	})
}

type auditWriter struct {
	http.ResponseWriter
	audit   *runAudit
	id      string
	status  int
	written int
}

func (w *auditWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *auditWriter) WriteHeader(status int) {
	if w.status != 0 {
		return
	}
	w.audit.record("requests", map[string]any{"kind": "response_headers", "req_id": w.id, "status": status, "headers": safeHeaders(w.Header(), w.audit.filter)})
	if w.audit.store.Err() != nil {
		panic(http.ErrAbortHandler)
	}
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}
func (w *auditWriter) Write(data []byte) (int, error) {
	_ = safeHeaders(w.Header(), w.audit.filter)
	// Retain the attempted write before delivery, but never label it accepted.
	w.audit.payload(w.id, "outgoing_attempt", data)
	if e := w.audit.store.Err(); e != nil {
		return 0, e
	}
	if w.status == 0 {
		w.WriteHeader(200)
	}
	n, e := w.ResponseWriter.Write(data)
	w.written += n
	w.audit.payload(w.id, "outgoing", data[:n])
	if captureErr := w.audit.store.Err(); captureErr != nil {
		e = errors.Join(e, captureErr)
	}
	if e != nil {
		w.audit.record("errors", map[string]any{"kind": "client_write", "req_id": w.id, "error": e.Error()})
	}
	return n, e
}

// Flush preserves the streaming interface used by the router. FlushError remains
// available to ResponseController callers; legacy Flusher callers cannot return
// an error, so abort their response on actual delivery failures. Unsupported
// optional flushing remains a no-op for legacy Flusher callers.
func (w *auditWriter) Flush() {
	if err := w.FlushError(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		panic(http.ErrAbortHandler)
	}
}
func (w *auditWriter) FlushError() error {
	if w.status == 0 {
		w.WriteHeader(200)
	}
	e := http.NewResponseController(w.ResponseWriter).Flush()
	if e != nil && !errors.Is(e, http.ErrNotSupported) {
		w.audit.record("errors", map[string]any{"kind": "client_flush", "req_id": w.id, "error": e.Error()})
	}
	// Preserve the controller's unsupported-capability signal for callers that
	// request an error result; it is not evidence of a failed delivery.
	return e
}

// auditedTransport preserves outbound requests and complete provider frames before
// returning them to the router. It retains successful and failed attempts alike.
type auditedTransport struct {
	base  http.RoundTripper
	audit *runAudit
}

func (t *auditedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if e := t.audit.store.Err(); e != nil {
		return nil, e
	}
	headers := safeHeaders(r.Header, t.audit.filter)
	id := modelrouter.RequestIDFromContext(r.Context())
	var body []byte
	var e error
	if r.Body != nil {
		body, e = io.ReadAll(r.Body)
		r.Body.Close()
		r.Body = io.NopCloser(bytes.NewReader(body))
	}
	t.audit.payload(id, "provider_request", body)
	t.audit.record("requests", map[string]any{"kind": "provider_request", "req_id": id, "method": r.Method, "url": r.URL.String(), "headers": headers})
	if e != nil {
		return nil, e
	}
	if e = t.audit.store.Err(); e != nil {
		return nil, e
	}
	response, e := t.base.RoundTrip(r)
	if e != nil {
		t.audit.record("errors", map[string]any{"kind": "provider_transport", "req_id": id, "error": e.Error()})
		return nil, e
	}
	t.audit.record("requests", map[string]any{"kind": "provider_headers", "req_id": id, "status": response.StatusCode, "headers": safeHeaders(response.Header, t.audit.filter)})
	if e = t.audit.store.Err(); e != nil {
		response.Body.Close()
		return nil, e
	}
	captured := &auditedBody{ReadCloser: response.Body, audit: t.audit, id: id, sse: strings.Contains(response.Header.Get("Content-Type"), "text/event-stream")}
	captured.progress = &auditProgressReader{Reader: response.Body}
	captured.reader = bufio.NewReader(captured.progress)
	response.Body = captured
	return response, nil
}

type auditedBody struct {
	io.ReadCloser
	reader   *bufio.Reader
	audit    *runAudit
	id       string
	sse      bool
	pending  []byte
	terminal error
	frame    uint64
	progress *auditProgressReader
}

// LastReadProgress exposes actual upstream bytes while complete response/frame
// buffering preserves redaction across arbitrary transport chunk boundaries.
func (b *auditedBody) LastReadProgress() time.Time {
	if b.progress == nil {
		return time.Time{}
	}
	b.progress.mu.Lock()
	defer b.progress.mu.Unlock()
	return b.progress.last
}

// SetReadWaitObserver is configured before reading. It marks only waits on the
// upstream body; redaction and checked local publication stay outside that wait.
func (b *auditedBody) SetReadWaitObserver(observer func(bool)) {
	b.progress.waitObserver = observer
}

type auditProgressReader struct {
	io.Reader
	waitObserver func(bool)
	mu           sync.Mutex
	last         time.Time
}

func (r *auditProgressReader) Read(p []byte) (int, error) {
	if r.waitObserver != nil {
		r.waitObserver(true)
		defer r.waitObserver(false)
	}
	n, err := r.Reader.Read(p)
	if n > 0 {
		r.mu.Lock()
		r.last = time.Now()
		r.mu.Unlock()
	}
	return n, err
}

// SetReadLimit is called before body reads by the router. Keep one extra byte
// so its existing overflow check can distinguish an exact-size body from excess.
// The limit wraps the underlying progress reader, bounding both buffering and
// read-ahead without exposing an unaudited partial body.
func (b *auditedBody) SetReadLimit(limit int64) {
	b.reader = bufio.NewReader(io.LimitReader(b.progress, limit+1))
}

func (b *auditedBody) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if len(b.pending) == 0 && b.terminal == nil {
		var data []byte
		var e error
		if b.sse {
			for {
				line, err := b.reader.ReadBytes('\n')
				data = append(data, line...)
				if err != nil {
					e = err
					break
				}
				if bytes.Equal(line, []byte("\n")) || bytes.Equal(line, []byte("\r\n")) {
					break
				}
			}
		} else {
			data, e = io.ReadAll(b.reader)
			if e == nil {
				e = io.EOF
			}
		}
		if len(data) > 0 {
			b.frame++
			b.audit.payload(b.id, "provider_response", data)
			b.audit.record("streams", map[string]any{"req_id": b.id, "frame": b.frame, "bytes": len(data), "sse": b.sse})
		}
		if e != nil && e != io.EOF {
			b.audit.record("errors", map[string]any{"kind": "provider_read", "req_id": b.id, "error": e.Error()})
		}
		if fatal := b.audit.store.Err(); fatal != nil {
			return 0, fatal
		}
		b.pending = data
		b.terminal = e
	}
	n := copy(p, b.pending)
	b.pending = b.pending[n:]
	if len(b.pending) == 0 {
		return n, b.terminal
	}
	return n, nil
}
