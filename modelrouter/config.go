// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

// Package modelrouter is the provider boundary every agent reaches for model
// inference. It owns three things and nothing else:
//
// - the typed, strictly validated configuration (`agents.json`) and its
// immutable resolved profiles;
// - provider catalog validation, used by the build-time validator and
// reused (never re-implemented) by the gateway;
// - selection, availability tracking and fallback across the configured
// providers, including the streaming/tool-side-effect boundary.
//
// The package imports ONLY the Go standard library. That is a deliberate
// dependency policy: the gateway is launched by shell launchers, on hosts
// where a module download may be impossible, and any third-party dependency
// would have to be vendored into this module and audited separately.
package modelrouter

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strings"
)

// SupportedSelectionModes is the complete set of selection modes.
//
// `price` asks each eligible provider's own catalog for the model's current
// price and takes the cheapest (input first, then output, then configured
// order). It makes network reads at selection time — `-resolve-choice` and the
// gateway's first sticky selection for a role; `preferred` and `random` never do.
var SupportedSelectionModes = []string{"preferred", "random", "price"}

// SupportedAPI is the only provider API adapter this package implements.
const SupportedAPI = "chat-completions"

// Config is the parsed, validated policy. It is immutable after Parse: every
// accessor returns copies or read-only values.
type Config struct {
	Providers map[string]ProviderConfig
	Agents    map[string]AgentConfig

	raw    []byte
	digest string
}

// ProviderConfig is one inference provider.
type ProviderConfig struct {
	API       string
	BaseURL   string
	APIKeyEnv string
	Models    map[string]ModelProfile
}

// ModelProfile combines an exact API model id with the request parameters a
// profile contributes. The id is the literal value sent to the provider;
// effort is never appended to it.
type ModelProfile struct {
	ID string
	// ContextWindowTokens is the model's TOTAL context window, in tokens, as
	// PUBLISHED BY THIS PROVIDER, declared per profile and REQUIRED for every
	// profile a role references. It is declared per profile
	// rather than per model id because the two catalogs can publish different
	// windows for the same exact model id (measured 2026-11-20: Gemini 4 Argon
	// is 1,000,000 at Vercel and 1,048,576 at OpenRouter), and the guard must
	// measure the prompt against the window of the endpoint it is about to
	// call. The pre-call context guard reads it; a guard that cannot know the
	// window must not silently pass, which is why an absent value is a
	// parse-time refusal naming the role/profile rather than a zero default.
	ContextWindowTokens int
	Parameters          map[string]any
}

// AgentConfig is one role's selection policy.
type AgentConfig struct {
	Selection string
	Choices   []Choice
}

// Choice is one provider/profile pair.
type Choice struct {
	Provider string
	Model    string
}

// ResolvedProfile is an immutable, fully resolved profile for one attempt.
type ResolvedProfile struct {
	Agent      string
	Provider   string
	Profile    string
	ModelID    string
	BaseURL    string
	APIKeyEnv  string
	Parameters map[string]any
	// ContextWindowTokens is the model's declared total context window, copied
	// from the profile so every attempt can measure its own prompt against the
	// model it is about to call.
	ContextWindowTokens int
}

// Effort reports the profile's configured reasoning effort ("" when the
// profile declares none).
func (p ResolvedProfile) Effort() string {
	effort, _ := reasoningEffort(p.Parameters)
	return effort
}

// Label is the stable "provider/profile" pair used in diagnostics and logs.
func (p ResolvedProfile) Label() string { return p.Provider + "/" + p.Profile }

// Digest is the hexadecimal SHA-256 of the exact configuration bytes that
// were parsed. It is what a validation report binds to a launch.
func (c *Config) Digest() string { return c.digest }

// Raw returns a copy of the configuration bytes.
func (c *Config) Raw() []byte { return append([]byte(nil), c.raw...) }

// Providers returns the configured provider ids in sorted order.
func (c *Config) ProviderIDs() []string {
	ids := make([]string, 0, len(c.Providers))
	for id := range c.Providers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// Roles returns the configured role ids in sorted order.
func (c *Config) Roles() []string {
	roles := make([]string, 0, len(c.Agents))
	for role := range c.Agents {
		roles = append(roles, role)
	}
	sort.Strings(roles)
	return roles
}

// Refusal is a named, actionable configuration or validation refusal. Its
// message is built from configuration values and catalog metadata only, never
// from a provider response body or a credential.
type Refusal struct{ Message string }

// Error returns the refusal message the caller sees.
func (r *Refusal) Error() string { return r.Message }

func refuse(format string, args ...any) error {
	return &Refusal{Message: fmt.Sprintf(format, args...)}
}

// ReservedParameterKeys may never appear in a profile's parameters: the
// adapter supplies them separately, and a profile that set them would be
// silently overriding request structure or authentication.
var ReservedParameterKeys = []string{
	"model", "messages", "stream", "stream_options", "tools", "tool_choice",
	"parallel_tool_calls", "api_key", "apiKey", "authorization", "Authorization",
	"headers", "auth",
}

// AllowedParameterKeys are the tuning parameters a profile may contribute.
// The list is an allowlist, not a denylist: anything else fails closed.
var AllowedParameterKeys = []string{
	"reasoning", "temperature", "top_p", "max_tokens", "max_completion_tokens",
	"top_k", "presence_penalty", "frequency_penalty", "seed", "stop",
}

var (
	envNamePattern   = regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`)
	profileNameRegex = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)
)

// LoadFile reads and parses the policy file at path.
func LoadFile(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, refuse("cannot read configuration %q: %v", path, err)
	}
	cfg, err := Parse(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return cfg, nil
}

// Parse strictly decodes and validates one configuration document.
func Parse(data []byte) (*Config, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, refuse("configuration is empty")
	}
	if err := checkDuplicateKeys(data); err != nil {
		return nil, err
	}
	if err := checkStructuralTypes(data); err != nil {
		return nil, err
	}
	var doc struct {
		Providers map[string]json.RawMessage `json:"providers"`
		Agents    map[string]json.RawMessage `json:"agents"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&doc); err != nil {
		return nil, refuse("configuration is not a valid policy document: %v", err)
	}
	if err := ensureEOF(decoder); err != nil {
		return nil, err
	}
	if len(doc.Providers) == 0 {
		return nil, refuse(`configuration must define at least one provider under "providers"`)
	}
	if len(doc.Agents) == 0 {
		return nil, refuse(`configuration must define at least one agent under "agents"`)
	}
	cfg := &Config{Providers: map[string]ProviderConfig{}, Agents: map[string]AgentConfig{}}
	for name, raw := range doc.Providers {
		provider, err := parseProvider(name, raw)
		if err != nil {
			return nil, err
		}
		cfg.Providers[name] = provider
	}
	for role, raw := range doc.Agents {
		agent, err := parseAgent(role, raw, cfg.Providers)
		if err != nil {
			return nil, err
		}
		cfg.Agents[role] = agent
	}
	// every profile a role actually REFERENCES must declare its
	// total context window. This runs after both halves are parsed so the
	// refusal can name the exact role choice and profile, and it is scoped to
	// referenced profiles only: an unreferenced profile contributes no request,
	// while a referenced one that cannot state its window would let the
	// pre-call guard pass silently — the hole this issue is about.
	for _, role := range cfg.Roles() {
		agent := cfg.Agents[role]
		for index, choice := range agent.Choices {
			profile := cfg.Providers[choice.Provider].Models[choice.Model]
			if profile.ContextWindowTokens <= 0 {
				return nil, refuse(
					"agents.%s.choices[%d]: provider=%s profile=%s\nmodel=%s: context_window_tokens is required for every profile referenced by a role",
					role, index, choice.Provider, choice.Model, profile.ID,
				)
			}
		}
	}
	sum := sha256.Sum256(data)
	cfg.raw = append([]byte(nil), data...)
	cfg.digest = hex.EncodeToString(sum[:])
	return cfg, nil
}

func ensureEOF(decoder *json.Decoder) error {
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return refuse("configuration has trailing content after the top-level object")
	}
	return nil
}

// checkDuplicateKeys walks the raw JSON token stream. encoding/json silently
// keeps the LAST duplicate key, which would let a later `"effort"` override a
// reviewed one, so duplicates are refused structurally at every depth.
func checkDuplicateKeys(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := walkJSON(decoder, "$"); err != nil {
		return err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return refuse("configuration has trailing content after the top-level object")
	}
	return nil
}

func walkJSON(decoder *json.Decoder, path string) error {
	token, err := decoder.Token()
	if err != nil {
		return refuse("configuration is not valid JSON: %v", err)
	}
	switch value := token.(type) {
	case json.Delim:
		switch value {
		case '{':
			seen := map[string]bool{}
			for decoder.More() {
				keyToken, err := decoder.Token()
				if err != nil {
					return refuse("configuration is not valid JSON: %v", err)
				}
				key, ok := keyToken.(string)
				if !ok {
					return refuse("configuration object key at %s is not a string", path)
				}
				if seen[key] {
					return refuse("duplicate JSON key %q at %s", key, path)
				}
				seen[key] = true
				if err := walkJSON(decoder, path+"."+key); err != nil {
					return err
				}
			}
			if _, err := decoder.Token(); err != nil {
				return refuse("configuration is not valid JSON: %v", err)
			}
		case '[':
			index := 0
			for decoder.More() {
				if err := walkJSON(decoder, fmt.Sprintf("%s[%d]", path, index)); err != nil {
					return err
				}
				index++
			}
			if _, err := decoder.Token(); err != nil {
				return refuse("configuration is not valid JSON: %v", err)
			}
		default:
			return refuse("unexpected JSON delimiter %q at %s", value, path)
		}
	}
	return nil
}

// checkStructuralTypes ensures the two documented containers are objects. It
// runs BEFORE the strict decode so a wrong container type is named clearly
// instead of surfacing as a generic unmarshal error.
func checkStructuralTypes(data []byte) error {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(data, &top); err != nil {
		return refuse("configuration is not valid JSON: %v", err)
	}
	for key := range top {
		if key != "providers" && key != "agents" {
			return refuse("unknown top-level key %q (allowed: providers, agents)", key)
		}
	}
	for _, key := range []string{"providers", "agents"} {
		raw, present := top[key]
		if !present {
			continue
		}
		var probe any
		if err := json.Unmarshal(raw, &probe); err != nil {
			return refuse("%q is not valid JSON: %v", key, err)
		}
		if _, ok := probe.(map[string]any); !ok {
			return refuse("%q must be a JSON object", key)
		}
	}
	return nil
}

func parseProvider(name string, raw json.RawMessage) (ProviderConfig, error) {
	var empty ProviderConfig
	if !profileNameRegex.MatchString(name) {
		return empty, refuse("provider id %q is not a valid identifier", name)
	}
	fields, err := objectFields(raw, "providers."+name)
	if err != nil {
		return empty, err
	}
	for key := range fields {
		switch key {
		case "api", "base_url", "api_key_env", "models":
		default:
			return empty, refuse("providers.%s: unknown key %q (allowed: api, base_url, api_key_env, models)", name, key)
		}
	}
	provider := ProviderConfig{}
	if provider.API, err = requiredString(fields, "api", "providers."+name); err != nil {
		return empty, err
	}
	if provider.API != SupportedAPI {
		return empty, refuse("providers.%s: unsupported api %q (supported: %s)", name, provider.API, SupportedAPI)
	}
	if provider.BaseURL, err = requiredString(fields, "base_url", "providers."+name); err != nil {
		return empty, err
	}
	if err := validateBaseURL(name, provider.BaseURL); err != nil {
		return empty, err
	}
	if provider.APIKeyEnv, err = requiredString(fields, "api_key_env", "providers."+name); err != nil {
		return empty, err
	}
	// An inline credential would be committed to the repository; only an
	// environment VARIABLE NAME is accepted here.
	if !envNamePattern.MatchString(provider.APIKeyEnv) {
		return empty, refuse("providers.%s: api_key_env %q must be an environment variable NAME (uppercase letters, digits, underscore), never an inline credential", name, provider.APIKeyEnv)
	}
	if _, err := requiredString(fields, "models", "providers."+name); err == nil {
		return empty, refuse("providers.%s: models must be an object of profiles, not a string", name)
	}
	modelsRaw, err := requiredRaw(fields, "models", "providers."+name)
	if err != nil {
		return empty, err
	}
	models, err := parseModels(name, modelsRaw)
	if err != nil {
		return empty, err
	}
	provider.Models = models
	return provider, nil
}

// validateBaseURL requires an absolute https endpoint. Plain http is accepted
// ONLY for a loopback host, which is what a local test double or a same-host
// relay needs; anything else must be TLS, so a production provider can never be
// downgraded to cleartext by a configuration edit.
func validateBaseURL(provider, raw string) error {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.User != nil {
		return refuse("providers.%s: base_url %q must be an absolute https URL without credentials, query or fragment", provider, raw)
	}
	switch parsed.Scheme {
	case "https":
	case "http":
		if !isLoopbackHost(parsed.Hostname()) {
			return refuse("providers.%s: base_url %q uses http for a non-loopback host; an external provider endpoint must be https", provider, raw)
		}
	default:
		return refuse("providers.%s: base_url %q must use the https scheme", provider, raw)
	}
	if strings.HasSuffix(raw, "/") {
		return refuse("providers.%s: base_url %q must not end with a slash", provider, raw)
	}
	return nil
}

func parseModels(provider string, raw json.RawMessage) (map[string]ModelProfile, error) {
	fields, err := objectFields(raw, "providers."+provider+".models")
	if err != nil {
		return nil, err
	}
	if len(fields) == 0 {
		return nil, refuse("providers.%s.models must define at least one profile", provider)
	}
	models := make(map[string]ModelProfile, len(fields))
	for name, profileRaw := range fields {
		if !profileNameRegex.MatchString(name) {
			return nil, refuse("providers.%s.models: profile name %q is not a valid identifier", provider, name)
		}
		profile, err := parseModelProfile(provider, name, profileRaw)
		if err != nil {
			return nil, err
		}
		models[name] = profile
	}
	return models, nil
}

func parseModelProfile(provider, name string, raw json.RawMessage) (ModelProfile, error) {
	empty := ModelProfile{}
	path := fmt.Sprintf("providers.%s.models.%s", provider, name)
	fields, err := objectFields(raw, path)
	if err != nil {
		return empty, err
	}
	for key := range fields {
		if key != "id" && key != "context_window_tokens" && key != "parameters" {
			return empty, refuse("%s: unknown key %q (allowed: id, context_window_tokens, parameters)", path, key)
		}
	}
	modelID, err := requiredString(fields, "id", path)
	if err != nil {
		return empty, err
	}
	if modelID == "" || strings.ContainsAny(modelID, " \t\r\n#") || strings.Contains(modelID, "?") {
		return empty, refuse("%s: id %q must be the exact API model id without whitespace, '#' or a query string", path, modelID)
	}
	profile := ModelProfile{ID: modelID}
	if rawWindow, present := fields["context_window_tokens"]; present {
		window, decodeErr := positiveInteger(rawWindow)
		if decodeErr != nil {
			return empty, refuse("%s: context_window_tokens %v", path, decodeErr)
		}
		profile.ContextWindowTokens = window
	}
	parametersRaw, present := fields["parameters"]
	if !present {
		return profile, nil
	}
	parameters, err := parseParameters(path, parametersRaw)
	if err != nil {
		return empty, err
	}
	profile.Parameters = parameters
	return profile, nil
}

// positiveInteger decodes a JSON value that must be a positive integer. A
// float, a numeric string, zero and a negative number are all refused BY NAME,
// because a context window of 0 would silently disarm the guard this key
// exists to arm.
func positiveInteger(raw json.RawMessage) (int, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return 0, fmt.Errorf("must be a positive integer")
	}
	number, ok := value.(json.Number)
	if !ok {
		return 0, fmt.Errorf("must be a positive integer")
	}
	parsed, err := number.Int64()
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("must be a positive integer (found %s)", number.String())
	}
	if int64(int(parsed)) != parsed {
		return 0, fmt.Errorf("is too large to represent (found %s)", number.String())
	}
	return int(parsed), nil
}

// parseParameters validates a profile's parameter block. Reserved keys are
// refused first so the refusal names the real problem; everything not on the
// allowlist is then refused by name.
func parseParameters(path string, raw json.RawMessage) (map[string]any, error) {
	fields, err := objectFields(raw, path+".parameters")
	if err != nil {
		return nil, err
	}
	parameters := map[string]any{}
	for key, value := range fields {
		for _, reserved := range ReservedParameterKeys {
			if key == reserved {
				return nil, refuse("%s.parameters: reserved key %q may not be set by a profile", path, key)
			}
		}
		if !containsString(AllowedParameterKeys, key) {
			return nil, refuse("%s.parameters: unsupported parameter %q (allowed: %s)", path, key, strings.Join(AllowedParameterKeys, ", "))
		}
		decoded, err := decodeJSONValue(value)
		if err != nil {
			return nil, refuse("%s.parameters.%s: %v", path, key, err)
		}
		parameters[key] = decoded
	}
	if rawReasoning, present := parameters["reasoning"]; present {
		reasoning, err := parseReasoning(path, rawReasoning)
		if err != nil {
			return nil, err
		}
		parameters["reasoning"] = reasoning
	}
	return parameters, nil
}

var reasoningKeys = []string{"effort", "enabled", "max_tokens", "summary"}

func parseReasoning(path string, value any) (map[string]any, error) {
	object, ok := value.(map[string]any)
	if !ok {
		return nil, refuse("%s.parameters.reasoning must be an object", path)
	}
	for key := range object {
		if !containsString(reasoningKeys, key) {
			return nil, refuse("%s.parameters.reasoning: unsupported key %q (allowed: %s)", path, key, strings.Join(reasoningKeys, ", "))
		}
	}
	if rawEffort, present := object["effort"]; present {
		effort, ok := rawEffort.(string)
		if !ok {
			return nil, refuse("%s.parameters.reasoning.effort must be a string", path)
		}
		if err := validateEffort(effort); err != nil {
			return nil, fmt.Errorf("%s.parameters.reasoning.effort: %w", path, err)
		}
	}
	return object, nil
}

// isLoopbackHost reports whether host names the local machine.
func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func validateEffort(effort string) error {
	if effort == "" {
		return refuse("effort must be non-empty")
	}
	if strings.ContainsAny(effort, " \t\r\n#/") {
		return refuse("effort %q must not contain whitespace, '#' or '/'", effort)
	}
	return nil
}

// reasoningEffort extracts the configured effort, if any.
func reasoningEffort(parameters map[string]any) (string, bool) {
	rawReasoning, present := parameters["reasoning"]
	if !present {
		return "", false
	}
	reasoning, ok := rawReasoning.(map[string]any)
	if !ok {
		return "", false
	}
	effort, ok := reasoning["effort"].(string)
	if !ok || effort == "" {
		return "", false
	}
	return effort, true
}

func parseAgent(role string, raw json.RawMessage, providers map[string]ProviderConfig) (AgentConfig, error) {
	empty := AgentConfig{}
	path := "agents." + role
	if !profileNameRegex.MatchString(role) {
		return empty, refuse("agent id %q is not a valid identifier", role)
	}
	fields, err := objectFields(raw, path)
	if err != nil {
		return empty, err
	}
	for key := range fields {
		if key != "selection" && key != "choices" {
			return empty, refuse("%s: unknown key %q (allowed: selection, choices)", path, key)
		}
	}
	selection, err := requiredString(fields, "selection", path)
	if err != nil {
		return empty, err
	}
	if !containsString(SupportedSelectionModes, selection) {
		return empty, refuse("%s: selection %q is not supported (supported: %s)", path, selection, strings.Join(SupportedSelectionModes, ", "))
	}
	choicesRaw, err := requiredRaw(fields, "choices", path)
	if err != nil {
		return empty, err
	}
	choices, err := parseChoices(path, choicesRaw, providers)
	if err != nil {
		return empty, err
	}
	return AgentConfig{Selection: selection, Choices: choices}, nil
}

type rawChoice struct {
	Provider *string `json:"provider"`
	Model    *string `json:"model"`
}

func parseChoices(path string, raw json.RawMessage, providers map[string]ProviderConfig) ([]Choice, error) {
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, refuse("%s.choices must be an array of {provider, model} objects", path)
	}
	if len(items) == 0 {
		return nil, refuse("%s.choices must not be empty", path)
	}
	choices := make([]Choice, 0, len(items))
	seen := map[string]int{}
	for index, item := range items {
		fields, err := objectFields(item, fmt.Sprintf("%s.choices[%d]", path, index))
		if err != nil {
			return nil, err
		}
		for key := range fields {
			if key != "provider" && key != "model" {
				return nil, refuse("%s.choices[%d]: unknown key %q (allowed: provider, model)", path, index, key)
			}
		}
		var choice rawChoice
		if err := json.Unmarshal(item, &choice); err != nil || choice.Provider == nil || choice.Model == nil {
			return nil, refuse("%s.choices[%d]: provider and model are both required strings", path, index)
		}
		provider, model := *choice.Provider, *choice.Model
		providerConfig, ok := providers[provider]
		if !ok {
			return nil, refuse("%s.choices[%d]: provider %q is not configured", path, index, provider)
		}
		if _, ok := providerConfig.Models[model]; !ok {
			return nil, refuse("%s.choices[%d]: profile %q is not defined under provider %q", path, index, model, provider)
		}
		if previous, duplicate := seen[provider]; duplicate {
			return nil, refuse("%s.choices[%d]: provider %q is already referenced by choices[%d]; a provider may appear at most once per agent", path, index, provider, previous)
		}
		seen[provider] = index
		choices = append(choices, Choice{Provider: provider, Model: model})
	}
	return choices, nil
}

// Resolve returns the immutable resolved profile for one role/choice.
func (c *Config) Resolve(role string, index int) (ResolvedProfile, error) {
	agent, ok := c.Agents[role]
	if !ok {
		return ResolvedProfile{}, refuse("agent %q is not configured (configured: %s)", role, strings.Join(c.Roles(), ", "))
	}
	if index < 0 || index >= len(agent.Choices) {
		return ResolvedProfile{}, refuse("agent %q has no choice %d", role, index)
	}
	choice := agent.Choices[index]
	provider := c.Providers[choice.Provider]
	profile := provider.Models[choice.Model]
	return ResolvedProfile{
		Agent: role, Provider: choice.Provider, Profile: choice.Model,
		ModelID: profile.ID, BaseURL: provider.BaseURL, APIKeyEnv: provider.APIKeyEnv,
		Parameters: copyMap(profile.Parameters), ContextWindowTokens: profile.ContextWindowTokens,
	}, nil
}

// Eligible returns every configured choice for role, in configured order.
func (c *Config) Eligible(role string) ([]ResolvedProfile, error) {
	agent, ok := c.Agents[role]
	if !ok {
		return nil, refuse("agent %q is not configured (configured: %s)", role, strings.Join(c.Roles(), ", "))
	}
	profiles := make([]ResolvedProfile, 0, len(agent.Choices))
	for index := range agent.Choices {
		profile, err := c.Resolve(role, index)
		if err != nil {
			return nil, err
		}
		profiles = append(profiles, profile)
	}
	return profiles, nil
}

func objectFields(raw json.RawMessage, path string) (map[string]json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return nil, refuse("%s must be a JSON object", path)
	}
	return fields, nil
}

func requiredRaw(fields map[string]json.RawMessage, key, path string) (json.RawMessage, error) {
	raw, present := fields[key]
	if !present {
		return nil, refuse("%s: missing required key %q", path, key)
	}
	return raw, nil
}

func requiredString(fields map[string]json.RawMessage, key, path string) (string, error) {
	raw, err := requiredRaw(fields, key, path)
	if err != nil {
		return "", err
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", refuse("%s: %q must be a string", path, key)
	}
	return value, nil
}

func decodeJSONValue(raw json.RawMessage) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, fmt.Errorf("is not valid JSON")
	}
	switch value.(type) {
	case map[string]any, []any, string, json.Number, bool, nil:
		return value, nil
	default:
		return nil, fmt.Errorf("has an unsupported JSON type")
	}
}

func containsString(values []string, value string) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}

func copyMap(source map[string]any) map[string]any {
	if source == nil {
		return nil
	}
	out := make(map[string]any, len(source))
	for key, value := range source {
		out[key] = copyValue(value)
	}
	return out
}

func copyValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		return copyMap(typed)
	case []any:
		out := make([]any, len(typed))
		for index, item := range typed {
			out[index] = copyValue(item)
		}
		return out
	default:
		return typed
	}
}
