// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// Provider endpoint paths. The provider's configured base_url is authoritative
// for requests; these are the documented catalog endpoints recorded in the
// report so a reader can see exactly what was fetched.
const (
	vercelCatalogEndpoint     = "https://ai-gateway.vercel.sh/v1/models"
	openrouterCatalogEndpoint = "https://openrouter.ai/api/v1/models"
)

// Catalog entry shapes. The two providers expose different metadata, so the
// parser is provider-specific by design: a single union parser would silently
// accept OpenRouter metadata for a Vercel entry (or the reverse), which is the
// substitution the issue forbids.
type CatalogEntry struct {
	Provider         string
	ID               string
	Type             string
	Tags             []string
	SupportedParams  []string
	ReasoningOptions []ReasoningOption
	SupportedEfforts []string
	OutputModalities []string
	DeprecatedAt     *string
	ExpirationDate   *string
	// ContextWindow is the provider-advertised total context window in tokens,
	// when the catalog states one. It is OPTIONAL metadata (the two catalogs
	// differ): the build-time validator cross-checks a profile's DECLARED
	// context_window_tokens against it where present and records the
	// declaration as "declared only" where absent. It is never
	// inferred from the other provider's entry for the same model id.
	ContextWindow int64
}

// ReasoningOption is one Vercel `reasoning_options[]` entry.
type ReasoningOption struct {
	Type   string
	Values []string
}

// ProviderCatalog is one fetched catalog, with the evidence needed to make a
// build's validation traceable: endpoint, fetch time and body digest.
type ProviderCatalog struct {
	Provider   string
	Endpoint   string
	FetchedAt  time.Time
	BodySHA256 string

	entries map[string]*CatalogEntry
	raw     map[string]json.RawMessage
	// errs records a provider entry that failed the strict per-entry contract.
	// The contract is enforced for REFERENCED entries only (the issue's own
	// rule): a provider may add an unreferenced model with different metadata,
	// and failing the whole catalog for it would block a configuration that
	// never mentions it. A referenced entry with a recorded error fails closed
	// with that exact diagnostic.
	errs map[string]error
}

// Entry returns one catalog entry by exact id.
func (c *ProviderCatalog) Entry(id string) (*CatalogEntry, bool) {
	entry, ok := c.entries[id]
	return entry, ok
}

// Len reports how many entries the catalog advertises.
func (c *ProviderCatalog) Len() int { return len(c.entries) }

// FetchOptions are the bounded network policy for a catalog fetch. Every field
// has a documented default; a zero value means "use the default".
type FetchOptions struct {
	Client         *http.Client
	Attempts       int
	AttemptTimeout time.Duration
	Backoff        [2]time.Duration
	OverallTimeout time.Duration
	Now            func() time.Time
}

// DefaultFetchOptions returns the contract in the issue: 10 s per attempt,
// three attempts, 500 ms then 1 s backoff on network/5xx/429 only, 30 s total.
func DefaultFetchOptions() FetchOptions {
	return FetchOptions{
		Attempts:       3,
		AttemptTimeout: 10 * time.Second,
		Backoff:        [2]time.Duration{500 * time.Millisecond, time.Second},
		OverallTimeout: 30 * time.Second,
		Now:            time.Now,
	}
}

func (o FetchOptions) normalized() FetchOptions {
	defaults := DefaultFetchOptions()
	if o.Attempts <= 0 {
		o.Attempts = defaults.Attempts
	}
	if o.AttemptTimeout <= 0 {
		o.AttemptTimeout = defaults.AttemptTimeout
	}
	if o.Backoff[0] <= 0 {
		o.Backoff[0] = defaults.Backoff[0]
	}
	if o.Backoff[1] <= 0 {
		o.Backoff[1] = defaults.Backoff[1]
	}
	if o.OverallTimeout <= 0 {
		o.OverallTimeout = defaults.OverallTimeout
	}
	if o.Now == nil {
		o.Now = defaults.Now
	}
	if o.Client == nil {
		o.Client = &http.Client{Transport: &http.Transport{
			Proxy:                  http.ProxyFromEnvironment,
			DisableCompression:     true,
			DialContext:            (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
			ForceAttemptHTTP2:      true,
			MaxResponseHeaderBytes: 64 << 10,
		}}
	}
	return o
}

// catalogBodyLimit bounds a catalog response. The two real catalogs are ~1 MiB
// of JSON; 8 MiB leaves generous head-room while still bounding memory.
const catalogBodyLimit = 8 << 20

func catalogEndpoint(provider string) string {
	switch provider {
	case "vercel":
		return vercelCatalogEndpoint
	case "openrouter":
		return openrouterCatalogEndpoint
	default:
		return ""
	}
}

// FetchCatalogs fetches every configured provider's catalog once. It is the
// only function in the package that performs a network read for validation,
// and it never runs per invocation: the router consumes the result.
func FetchCatalogs(ctx context.Context, cfg *Config, options FetchOptions) (map[string]*ProviderCatalog, error) {
	options = options.normalized()
	catalogs := map[string]*ProviderCatalog{}
	for _, provider := range cfg.ProviderIDs() {
		if catalogEndpoint(provider) == "" {
			return nil, refuse("providers.%s: no catalog client is implemented for this provider", provider)
		}
		catalog, err := fetchCatalog(ctx, provider, cfg.Providers[provider], options)
		if err != nil {
			return nil, err
		}
		catalogs[provider] = catalog
	}
	return catalogs, nil
}

type catalogRetryableError struct{ err error }

func (e *catalogRetryableError) Error() string { return e.err.Error() }
func (e *catalogRetryableError) Unwrap() error { return e.err }

func fetchCatalog(ctx context.Context, provider string, config ProviderConfig, options FetchOptions) (*ProviderCatalog, error) {
	endpoint := catalogEndpoint(provider)
	if config.BaseURL != "" {
		endpoint = strings.TrimSuffix(config.BaseURL, "/") + "/models"
	}
	overall, cancel := context.WithTimeout(ctx, options.OverallTimeout)
	defer cancel()
	apiKey := os.Getenv(config.APIKeyEnv)
	var lastErr error
	for attempt := 1; attempt <= options.Attempts; attempt++ {
		body, err := fetchOnce(overall, options, endpoint, apiKey)
		if err == nil {
			catalog, parseErr := parseCatalog(provider, endpoint, body, options.Now())
			if parseErr != nil {
				return nil, parseErr
			}
			return catalog, nil
		}
		lastErr = err
		var retryable *catalogRetryableError
		if !errors.As(err, &retryable) || attempt == options.Attempts {
			break
		}
		delay := options.Backoff[0]
		if attempt > 1 {
			delay = options.Backoff[1]
		}
		select {
		case <-overall.Done():
			return nil, refuse("%s catalog fetch for %s exceeded the overall timeout: %v", provider, endpoint, overall.Err())
		case <-time.After(delay):
		}
	}
	return nil, refuse("%s catalog fetch for %s failed: %v", provider, endpoint, lastErr)
}

// fetchOnce performs one bounded attempt. Only a network failure, a 5xx or a
// 429 is classified retryable; a 4xx (including 401/403) is terminal, because
// retrying a refusal spends the operator's time without changing the answer.
func fetchOnce(ctx context.Context, options FetchOptions, endpoint, apiKey string) ([]byte, error) {
	attemptCtx, cancel := context.WithTimeout(ctx, options.AttemptTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(attemptCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, &catalogRetryableError{err: fmt.Errorf("request construction: %w", err)}
	}
	request.Header.Set("Accept", "application/json")
	if apiKey != "" {
		request.Header.Set("Authorization", "Bearer "+apiKey)
	}
	response, err := options.Client.Do(request)
	if err != nil {
		return nil, &catalogRetryableError{err: fmt.Errorf("transport: %w", err)}
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, catalogBodyLimit+1))
	if err != nil {
		return nil, &catalogRetryableError{err: fmt.Errorf("read: %w", err)}
	}
	if len(body) > catalogBodyLimit {
		return nil, refuse("catalog response from %s exceeded %d bytes", endpoint, catalogBodyLimit)
	}
	if response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500 {
		// The body of a failed provider response is never echoed or logged.
		return nil, &catalogRetryableError{err: fmt.Errorf("status %d", response.StatusCode)}
	}
	if response.StatusCode < 200 || response.StatusCode > 299 {
		return nil, refuse("catalog fetch from %s returned status %d", endpoint, response.StatusCode)
	}
	return body, nil
}

// parseCatalog decodes the catalog envelope and then every entry with the
// provider-specific required-key contract.
func parseCatalog(provider, endpoint string, body []byte, now time.Time) (*ProviderCatalog, error) {
	sum := sha256.Sum256(body)
	catalog := &ProviderCatalog{
		Provider: provider, Endpoint: endpoint, FetchedAt: now.UTC(),
		BodySHA256: hex.EncodeToString(sum[:]),
		entries:    map[string]*CatalogEntry{}, raw: map[string]json.RawMessage{},
		errs: map[string]error{},
	}
	items, err := catalogItems(body)
	if err != nil {
		return nil, refuse("%s catalog response is malformed: %v", provider, err)
	}
	if len(items) == 0 {
		return nil, refuse("%s catalog response contains no models", provider)
	}
	for index, item := range items {
		var identity struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(item, &identity); err != nil || identity.ID == "" {
			return nil, refuse("%s catalog entry %d carries no usable id", provider, index)
		}
		if _, duplicate := catalog.raw[identity.ID]; duplicate {
			return nil, refuse("%s catalog entry %d: duplicate model id %q", provider, index, identity.ID)
		}
		catalog.raw[identity.ID] = item
		entry, _, err := parseCatalogEntry(provider, item)
		if err != nil {
			catalog.errs[identity.ID] = err
			continue
		}
		catalog.entries[identity.ID] = entry
	}
	return catalog, nil
}

func catalogItems(body []byte) ([]json.RawMessage, error) {
	var envelope struct {
		Data []json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err == nil && envelope.Data != nil {
		return envelope.Data, nil
	}
	var bare []json.RawMessage
	if err := json.Unmarshal(body, &bare); err != nil {
		return nil, refuse("expected an object with a data array or a bare array")
	}
	return bare, nil
}

// Required keys per provider. Missing metadata is a hard failure: treating an
// absent field as "supported" is exactly the silent downgrade the issue bans.
var vercelRequiredKeys = []string{"id", "type", "tags", "supported_parameters", "reasoning_options"}
var openrouterRequiredKeys = []string{"id", "architecture", "supported_parameters", "reasoning", "expiration_date"}

func requiredCatalogKeys(provider string) []string {
	if provider == "vercel" {
		return vercelRequiredKeys
	}
	return openrouterRequiredKeys
}

func parseCatalogEntry(provider string, item json.RawMessage) (*CatalogEntry, json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(item, &fields); err != nil || fields == nil {
		return nil, nil, refuse("%s catalog entry is not an object", provider)
	}
	for _, key := range requiredCatalogKeys(provider) {
		if _, present := fields[key]; !present {
			return nil, nil, refuse("%s catalog entry: missing required catalog metadata key %s", provider, key)
		}
	}
	entry := &CatalogEntry{Provider: provider}
	if err := json.Unmarshal(fields["id"], &entry.ID); err != nil || entry.ID == "" {
		return nil, nil, refuse("%s catalog entry: id must be a non-empty string", provider)
	}
	if provider == "vercel" {
		if err := json.Unmarshal(fields["type"], &entry.Type); err != nil {
			return nil, nil, refuse("%s catalog entry %q: type must be a string", provider, entry.ID)
		}
		if err := json.Unmarshal(fields["tags"], &entry.Tags); err != nil {
			return nil, nil, refuse("%s catalog entry %q: tags must be an array of strings", provider, entry.ID)
		}
		if err := json.Unmarshal(fields["supported_parameters"], &entry.SupportedParams); err != nil {
			return nil, nil, refuse("%s catalog entry %q: supported_parameters must be an array of strings", provider, entry.ID)
		}
		if err := json.Unmarshal(fields["reasoning_options"], &entry.ReasoningOptions); err != nil {
			return nil, nil, refuse("%s catalog entry %q: reasoning_options must be an array of {type, values}", provider, entry.ID)
		}
		if raw, present := fields["deprecated_at"]; present && !isJSONNull(raw) {
			var value string
			if err := json.Unmarshal(raw, &value); err != nil {
				return nil, nil, refuse("%s catalog entry %q: deprecated_at must be null or an RFC3339/YYYY-MM-DD string", provider, entry.ID)
			}
			entry.DeprecatedAt = &value
		}
		if err := parseCatalogContextWindow(provider, entry, fields); err != nil {
			return nil, nil, err
		}
		return entry, item, nil
	}
	var architecture struct {
		OutputModalities []string `json:"output_modalities"`
	}
	if err := json.Unmarshal(fields["architecture"], &architecture); err != nil {
		return nil, nil, refuse("%s catalog entry %q: architecture.output_modalities must be an array of strings", provider, entry.ID)
	}
	entry.OutputModalities = architecture.OutputModalities
	if err := json.Unmarshal(fields["supported_parameters"], &entry.SupportedParams); err != nil {
		return nil, nil, refuse("%s catalog entry %q: supported_parameters must be an array of strings", provider, entry.ID)
	}
	var reasoning struct {
		SupportedEfforts []string `json:"supported_efforts"`
	}
	if err := json.Unmarshal(fields["reasoning"], &reasoning); err != nil {
		return nil, nil, refuse("%s catalog entry %q: reasoning.supported_efforts must be an array of strings", provider, entry.ID)
	}
	entry.SupportedEfforts = reasoning.SupportedEfforts
	if raw, present := fields["expiration_date"]; present && !isJSONNull(raw) {
		var value string
		if err := json.Unmarshal(raw, &value); err != nil {
			return nil, nil, refuse("%s catalog entry %q: expiration_date must be null or an RFC3339/YYYY-MM-DD string", provider, entry.ID)
		}
		entry.ExpirationDate = &value
	}
	if err := parseCatalogContextWindow(provider, entry, fields); err != nil {
		return nil, nil, err
	}
	return entry, item, nil
}

// parseCatalogContextWindow records a provider-advertised total context window
// when the catalog states one. The KEY is provider-specific by design, exactly
// like every other metadata field in this parser: the Vercel catalog spells it
// `context_window`, the OpenRouter catalog `context_length`, and binding one
// provider's key to the other's entry would be the substitution the package
// forbids. The window is OPTIONAL metadata, so an absent value leaves
// ContextWindow zero and the build report records the profile's declaration as
// "declared only". A PRESENT but malformed value is refused
// rather than ignored: silently discarding it would make a cross-check
// disappear.
func parseCatalogContextWindow(provider string, entry *CatalogEntry, fields map[string]json.RawMessage) error {
	key := "context_window"
	if provider != "vercel" {
		key = "context_length"
	}
	raw, present := fields[key]
	if !present || isJSONNull(raw) {
		return nil
	}
	var value int64
	if err := json.Unmarshal(raw, &value); err != nil || value <= 0 {
		return refuse("%s catalog entry %q: %s must be a positive integer", provider, entry.ID, key)
	}
	entry.ContextWindow = value
	return nil
}

func isJSONNull(raw json.RawMessage) bool {
	return len(bytes.TrimSpace(raw)) == 0 || string(bytes.TrimSpace(raw)) == "null"
}

// Diagnostic renders the issue's diagnostic shape:
//
//	agents.orchestrator.choices[1]: provider=openrouter profile=gemini-argon-max
//	model=google/gemini-4-argon: reasoning.effort="max" is unsupported
//	allowed values: low, medium, high
type Diagnostic struct {
	Agent       string
	ChoiceIndex int
	Provider    string
	Profile     string
	ModelID     string
	Problem     string
}

// String renders the diagnostic for a log line.
func (d Diagnostic) String() string {
	return fmt.Sprintf("agents.%s.choices[%d]: provider=%s profile=%s\nmodel=%s: %s",
		d.Agent, d.ChoiceIndex, d.Provider, d.Profile, d.ModelID, d.Problem)
}

// ValidateCatalogs checks every distinct referenced provider/profile pair
// against its provider's catalog. It returns one diagnostic per failure and
// nil when the packaged configuration is fully supported.
func ValidateCatalogs(cfg *Config, catalogs map[string]*ProviderCatalog, now time.Time) []Diagnostic {
	diagnostics := []Diagnostic{}
	roles := cfg.Roles()
	for _, role := range roles {
		agent := cfg.Agents[role]
		for index, choice := range agent.Choices {
			profile, err := cfg.Resolve(role, index)
			if err != nil {
				continue
			}
			catalog, ok := catalogs[choice.Provider]
			base := Diagnostic{Agent: role, ChoiceIndex: index, Provider: choice.Provider, Profile: choice.Model, ModelID: profile.ModelID}
			if !ok {
				base.Problem = "provider catalog was not fetched"
				diagnostics = append(diagnostics, base)
				continue
			}
			if parseErr, failed := catalog.errs[profile.ModelID]; failed {
				// The REFERENCED entry is the one whose metadata is enforced.
				base.Problem = parseErr.Error()
				diagnostics = append(diagnostics, base)
				continue
			}
			entry, found := catalog.Entry(profile.ModelID)
			if !found {
				base.Problem = fmt.Sprintf("model %q does not appear in the %s catalog", profile.ModelID, choice.Provider)
				diagnostics = append(diagnostics, base)
				continue
			}
			for _, problem := range entryProblems(entry, profile, now) {
				failure := base
				failure.Problem = problem
				diagnostics = append(diagnostics, failure)
			}
		}
	}
	return diagnostics
}

func entryProblems(entry *CatalogEntry, profile ResolvedProfile, now time.Time) []string {
	problems := []string{}
	if problem := capabilityProblem(entry); problem != "" {
		problems = append(problems, problem)
	}
	if problem := effortProblem(entry, profile); problem != "" {
		problems = append(problems, problem)
	}
	if problem := contextWindowProblem(entry, profile); problem != "" {
		problems = append(problems, problem)
	}
	if problem := deprecationProblem(entry, now); problem != "" {
		problems = append(problems, problem)
	}
	return problems
}

// contextWindowProblem cross-checks the profile's DECLARED context window
// against catalog metadata where the provider advertises one.
// When the catalog advertises none, there is nothing to disagree with: the
// declaration is recorded as "declared only" by BuildReport instead of being
// treated as verified.
func contextWindowProblem(entry *CatalogEntry, profile ResolvedProfile) string {
	if entry.ContextWindow <= 0 {
		return ""
	}
	if int64(profile.ContextWindowTokens) != entry.ContextWindow {
		return fmt.Sprintf("context_window_tokens=%d does not match the catalog's context_window=%d", profile.ContextWindowTokens, entry.ContextWindow)
	}
	return ""
}

func capabilityProblem(entry *CatalogEntry) string {
	if entry.Provider == "vercel" {
		if entry.Type != "language" {
			return fmt.Sprintf("model type is %q; text generation requires \"language\"", entry.Type)
		}
		if !containsString(entry.SupportedParams, "tools") {
			return "supported_parameters does not include \"tools\"; tool calling is required"
		}
		if !containsString(entry.Tags, "tool-use") {
			return "tags does not include \"tool-use\"; tool calling is required"
		}
		return ""
	}
	if !containsString(entry.OutputModalities, "text") {
		return "architecture.output_modalities does not include \"text\""
	}
	if !containsString(entry.SupportedParams, "tools") {
		return "supported_parameters does not include \"tools\"; tool calling is required"
	}
	return ""
}

// effortProblem validates the configured effort against that model's own
// advertised values. An effort-less profile is accepted when the entry
// advertises effort CONTROL (so omitting it selects the provider default); a
// profile that names an effort the model does not advertise is a hard failure
// with the allowed values listed.
func effortProblem(entry *CatalogEntry, profile ResolvedProfile) string {
	effort, hasEffort := reasoningEffort(profile.Parameters)
	if entry.Provider == "vercel" {
		allowed := []string{}
		hasEffortControl := false
		for _, option := range entry.ReasoningOptions {
			if option.Type != "effort" {
				continue
			}
			hasEffortControl = true
			allowed = append(allowed, option.Values...)
		}
		if !hasEffort {
			if hasEffortControl {
				return ""
			}
			return fmt.Sprintf("profile declares no reasoning.effort and model %q advertises no effort control", entry.ID)
		}
		if !hasEffortControl {
			return fmt.Sprintf("reasoning.effort=%q is unsupported: model %q advertises no effort control\nallowed values: none", effort, entry.ID)
		}
		if !containsString(allowed, effort) {
			return fmt.Sprintf("reasoning.effort=%q is unsupported\nallowed values: %s", effort, strings.Join(allowed, ", "))
		}
		return ""
	}
	allowed := entry.SupportedEfforts
	if !hasEffort {
		if len(allowed) > 0 {
			return ""
		}
		return fmt.Sprintf("profile declares no reasoning.effort and model %q advertises no supported effort", entry.ID)
	}
	if len(allowed) == 0 {
		return fmt.Sprintf("reasoning.effort=%q is unsupported\nallowed values: none", effort)
	}
	if !containsString(allowed, effort) {
		return fmt.Sprintf("reasoning.effort=%q is unsupported\nallowed values: %s", effort, strings.Join(allowed, ", "))
	}
	return ""
}

// deprecationProblem applies the per-provider lifecycle rule. The two
// providers genuinely differ: Vercel omits deprecated_at on active models
// (the documented exception), while OpenRouter always carries
// expiration_date and uses null for active.
func deprecationProblem(entry *CatalogEntry, now time.Time) string {
	value := entry.DeprecatedAt
	field := "deprecated_at"
	if entry.Provider != "vercel" {
		value = entry.ExpirationDate
		field = "expiration_date"
	}
	if value == nil {
		return ""
	}
	parsed, err := parseCatalogTime(*value)
	if err != nil {
		return fmt.Sprintf("%s=%q is not a parseable RFC3339 or YYYY-MM-DD timestamp", field, *value)
	}
	if !parsed.After(now.UTC()) {
		return fmt.Sprintf("%s=%q: model is retired or retiring (%s)", field, *value, parsed.UTC().Format(time.RFC3339))
	}
	return ""
}

// parseCatalogTime accepts RFC3339 and the date-only form both providers use.
func parseCatalogTime(value string) (time.Time, error) {
	value = strings.TrimSpace(value)
	if parsed, err := time.Parse(time.RFC3339, value); err == nil {
		return parsed, nil
	}
	parsed, err := time.Parse("2006-01-02", value)
	if err != nil {
		return time.Time{}, err
	}
	return parsed, nil
}

// ValidationReport is the traceable artifact a launch binds to.
type ValidationReport struct {
	Mode         string           `json:"mode"`
	ConfigSHA256 string           `json:"config_sha256"`
	ValidatedAt  string           `json:"validated_at"`
	Models       []ReportModel    `json:"models"`
	Diagnostics  []string         `json:"diagnostics"`
	Providers    []ProviderReport `json:"providers"`
}

// ReportModel is one validated provider/profile/model triple.
type ReportModel struct {
	Agent    string `json:"agent"`
	Provider string `json:"provider"`
	Profile  string `json:"profile"`
	ModelID  string `json:"model"`
	Effort   string `json:"effort,omitempty"`
	// ContextWindowTokens is the DECLARED total context window the pre-call
	// guard measures against, and ContextWindowSource says whether the fetched
	// provider catalog corroborated that declaration ("catalog") or advertised
	// none this gateway reads ("declared_only"). The second case is recorded,
	// never silently treated as verified.
	ContextWindowTokens int    `json:"context_window_tokens"`
	ContextWindowSource string `json:"context_window_source"`
}

// The two context-window provenance values a report may carry.
const (
	ContextWindowSourceCatalog      = "catalog"
	ContextWindowSourceDeclaredOnly = "declared_only"
)

// ProviderReport is the per-provider provenance block.
type ProviderReport struct {
	Name          string `json:"name"`
	Endpoint      string `json:"endpoint"`
	FetchedAt     string `json:"fetched_at"`
	CatalogSHA256 string `json:"catalog_sha256"`
}

// ReportMode names the two modes a report may carry.
const (
	ModeLive    = "live"
	ModeOffline = "offline"
)

// BuildReport assembles the validation report for a successful run.
func BuildReport(cfg *Config, catalogs map[string]*ProviderCatalog, mode string, now time.Time) *ValidationReport {
	report := &ValidationReport{
		Mode: mode, ConfigSHA256: cfg.Digest(), ValidatedAt: now.UTC().Format(time.RFC3339),
		Models: []ReportModel{}, Diagnostics: []string{}, Providers: []ProviderReport{},
	}
	for _, role := range cfg.Roles() {
		profiles, err := cfg.Eligible(role)
		if err != nil {
			continue
		}
		for _, profile := range profiles {
			report.Models = append(report.Models, ReportModel{
				Agent: role, Provider: profile.Provider, Profile: profile.Profile,
				ModelID: profile.ModelID, Effort: profile.Effort(),
				ContextWindowTokens: profile.ContextWindowTokens,
				ContextWindowSource: contextWindowReportSource(profile, catalogs),
			})
		}
	}
	providers := make([]string, 0, len(catalogs))
	for provider := range catalogs {
		providers = append(providers, provider)
	}
	sort.Strings(providers)
	for _, provider := range providers {
		catalog := catalogs[provider]
		report.Providers = append(report.Providers, ProviderReport{
			Name: provider, Endpoint: catalog.Endpoint,
			FetchedAt: catalog.FetchedAt.UTC().Format(time.RFC3339), CatalogSHA256: catalog.BodySHA256,
		})
	}
	return report
}

// contextWindowReportSource reports HOW a profile's declared context window
// was corroborated: the provider catalog states the same model's window, or the
// catalog states none and the declaration stands alone. The absence of catalog
// metadata is the ordinary case for one configured provider, not a failure
func contextWindowReportSource(profile ResolvedProfile, catalogs map[string]*ProviderCatalog) string {
	catalog, ok := catalogs[profile.Provider]
	if ok {
		if entry, found := catalog.Entry(profile.ModelID); found && entry.ContextWindow > 0 {
			return ContextWindowSourceCatalog
		}
	}
	return ContextWindowSourceDeclaredOnly
}

// Write stores the report atomically (temp file + rename) with 0644 so a
// reader never observes a partially written document.
func (r *ValidationReport) Write(path string) error {
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return refuse("cannot encode validation report: %v", err)
	}
	data = append(data, '\n')
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return refuse("cannot create validation report directory: %v", err)
	}
	temp := path + ".tmp"
	if err := os.WriteFile(temp, data, 0o644); err != nil {
		return refuse("cannot write validation report %q: %v", path, err)
	}
	if err := os.Rename(temp, path); err != nil {
		return refuse("cannot publish validation report %q: %v", path, err)
	}
	return nil
}

// VerifyReport enforces the launch binding: the report must describe a LIVE,
// CLEAN, COMPLETE validation of the exact configuration bytes being launched.
// A report is an artifact a launcher trusts without re-deriving anything, so
// every field it must prove is checked HERE:
// - mode is live;
// - the configuration digest matches the file about to be launched;
// - a `diagnostics` array is PRESENT and EMPTY (a missing field is not proof
// of a clean run, and a non-empty one is a failed run);
// - `models` and `providers` are non-empty (an empty report proves nothing).
func VerifyReport(path, configDigest string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return refuse("validation report %q is missing or unreadable (%v); run go run ./cmd/validate-models first", path, err)
	}
	var report ValidationReport
	if err := json.Unmarshal(data, &report); err != nil {
		return refuse("validation report %q is not valid JSON: %v", path, err)
	}
	if report.Mode != ModeLive {
		return refuse("validation report %q was produced in %q mode; a launch requires mode %q", path, report.Mode, ModeLive)
	}
	if report.ConfigSHA256 != configDigest {
		return refuse("validation report %q is stale: it describes configuration %s but the current file is %s; re-run go run ./cmd/validate-models", path, shortDigest(report.ConfigSHA256), shortDigest(configDigest))
	}
	if report.Diagnostics == nil {
		return refuse("validation report %q records no diagnostics field, so it cannot prove a clean validation; re-run go run ./cmd/validate-models", path)
	}
	if len(report.Diagnostics) > 0 {
		return refuse("validation report %q records %d diagnostic failure(s); fix agents.json and re-run go run ./cmd/validate-models", path, len(report.Diagnostics))
	}
	if len(report.Models) == 0 || len(report.Providers) == 0 {
		return refuse("validation report %q is incomplete (models=%d providers=%d); re-run go run ./cmd/validate-models", path, len(report.Models), len(report.Providers))
	}
	return nil
}

func shortDigest(digest string) string {
	if len(digest) > 12 {
		return digest[:12]
	}
	return digest
}

// Snapshot is the committed offline catalog fixture.
type Snapshot struct {
	GeneratedAt string                      `json:"generated_at"`
	Providers   map[string]SnapshotProvider `json:"providers"`
}

// SnapshotProvider is one provider's captured catalog.
type SnapshotProvider struct {
	Endpoint      string                     `json:"endpoint"`
	FetchedAt     string                     `json:"fetched_at"`
	CatalogSHA256 string                     `json:"catalog_sha256"`
	Models        map[string]json.RawMessage `json:"models"`
}

// WriteSnapshot captures the fetched catalogs as a committed snapshot.
func WriteSnapshot(path string, catalogs map[string]*ProviderCatalog, now time.Time) error {
	snapshot := Snapshot{GeneratedAt: now.UTC().Format(time.RFC3339), Providers: map[string]SnapshotProvider{}}
	for provider, catalog := range catalogs {
		providerSnapshot := SnapshotProvider{
			Endpoint: catalog.Endpoint, FetchedAt: catalog.FetchedAt.UTC().Format(time.RFC3339),
			CatalogSHA256: catalog.BodySHA256, Models: map[string]json.RawMessage{},
		}
		for id, raw := range catalog.raw {
			providerSnapshot.Models[id] = raw
		}
		snapshot.Providers[provider] = providerSnapshot
	}
	data, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return refuse("cannot encode catalog snapshot: %v", err)
	}
	data = append(data, '\n')
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return refuse("cannot write catalog snapshot %q: %v", path, err)
	}
	return nil
}

// LoadSnapshot reads a committed snapshot and rebuilds catalogs through the
// SAME per-entry parser, so offline validation cannot be laxer than live.
func LoadSnapshot(path string) (map[string]*ProviderCatalog, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, refuse("cannot read catalog snapshot %q: %v", path, err)
	}
	var snapshot Snapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return nil, refuse("catalog snapshot %q is not valid JSON: %v", path, err)
	}
	if len(snapshot.Providers) == 0 {
		return nil, refuse("catalog snapshot %q defines no providers", path)
	}
	catalogs := map[string]*ProviderCatalog{}
	for provider, providerSnapshot := range snapshot.Providers {
		catalog := &ProviderCatalog{
			Provider: provider, Endpoint: providerSnapshot.Endpoint,
			BodySHA256: providerSnapshot.CatalogSHA256,
			entries:    map[string]*CatalogEntry{}, raw: map[string]json.RawMessage{},
			errs: map[string]error{},
		}
		if providerSnapshot.FetchedAt != "" {
			if parsed, err := time.Parse(time.RFC3339, providerSnapshot.FetchedAt); err == nil {
				catalog.FetchedAt = parsed
			}
		}
		if len(providerSnapshot.Models) == 0 {
			return nil, refuse("catalog snapshot %q: provider %q captured no models", path, provider)
		}
		for id, raw := range providerSnapshot.Models {
			var identity struct {
				ID string `json:"id"`
			}
			if err := json.Unmarshal(raw, &identity); err != nil || identity.ID != id {
				return nil, refuse("catalog snapshot %q: provider %q entry key %q does not match its id", path, provider, id)
			}
			catalog.raw[id] = raw
			entry, _, err := parseCatalogEntry(provider, raw)
			if err != nil {
				catalog.errs[id] = err
				continue
			}
			catalog.entries[id] = entry
		}
		catalogs[provider] = catalog
	}
	return catalogs, nil
}
