// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package runstore

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// SinkConfig describes one HTTP record sink. Any endpoint that accepts a
// versioned body and answers 2xx is a sink; nothing about the receiving project
// is assumed here, and Klipspringer is one implementer among whatever others an
// operator chooses.
type SinkConfig struct {
	// Endpoint is where records are posted. http and https only.
	Endpoint string
	// TokenEnv names the environment variable holding a bearer token. The
	// token is read at post time and never travels in argv or configuration.
	TokenEnv string
	// Timeout bounds one attempt. Zero uses ten seconds.
	Timeout time.Duration
	// Attempts bounds the posts per body, including the first. Zero uses three.
	Attempts int
	// RetryDelay is the first backoff interval; it doubles per attempt. Zero
	// uses 100ms and a negative value disables waiting.
	RetryDelay time.Duration
}

// poster retries one encoded body against the configured endpoint.
type poster func(body []byte) error

// newPoster resolves a sink configuration into a posting function, or returns
// the reason it cannot work. Configuration is checked here rather than on the
// first request: a silently disabled sink is a run whose evidence quietly stops
// being complete.
func newPoster(config SinkConfig) (poster, string, error) {
	endpoint := strings.TrimSpace(config.Endpoint)
	parsed, err := url.Parse(endpoint)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, endpoint, fmt.Errorf("record sink %q is not an http(s) URL", config.Endpoint)
	}
	timeout := config.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	attempts := config.Attempts
	if attempts <= 0 {
		attempts = 3
	}
	delay := config.RetryDelay
	if delay == 0 {
		delay = 100 * time.Millisecond
	}
	if delay < 0 {
		delay = 0
	}
	client := &http.Client{Timeout: timeout}
	post := func(body []byte) error {
		var token string
		if config.TokenEnv != "" {
			token = strings.TrimSpace(os.Getenv(config.TokenEnv))
			if token == "" {
				return fmt.Errorf("record sink token environment %s is empty", config.TokenEnv)
			}
		}
		var failure error
		for attempt := 0; attempt < attempts; attempt++ {
			if attempt > 0 && delay > 0 {
				time.Sleep(delay << (attempt - 1))
			}
			if failure = postBody(client, endpoint, token, body); failure == nil {
				return nil
			}
		}
		return fmt.Errorf("record sink %s: %w after %d attempt(s)", endpoint, failure, attempts)
	}
	return post, endpoint, nil
}

// postBody sends one encoded body and reports anything that is not a 2xx.
func postBody(client *http.Client, endpoint, token string, body []byte) error {
	request, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode > 299 {
		return fmt.Errorf("status %d", response.StatusCode)
	}
	return nil
}

func sha256Hex(records []byte) string {
	sum := sha256.Sum256(records)
	return hex.EncodeToString(sum[:])
}
