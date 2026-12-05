// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/ayode-institute/blesbok/records"
)

// ReviewCorrelation is the wire correlation this gateway carries on a request
// and stamps on its records. Correlation locates evidence; it grants no review or
// repository authority, and this gateway never interprets the identifiers.
type ReviewCorrelation = records.Correlation

// ReviewCorrelationHeader is the request header that carries the caller's review correlation.
const ReviewCorrelationHeader = "X-Klipspringer-Correlation"
const maxReviewCorrelationHeaderBytes = records.MaxRecordBytes

// ErrReviewCorrelation reports a correlation value this gateway refuses.
var ErrReviewCorrelation = errors.New("invalid review correlation")

type reviewCorrelationKey struct{}

func unattributedReviewCorrelation() ReviewCorrelation {
	return ReviewCorrelation{Version: 1, Mode: "unattributed", Reason: "not-supplied"}
}

// ReviewCorrelationFromHeader distinguishes absent attribution from malformed
// attribution. Duplicate header values and ambiguous JSON refuse before routing.
func ReviewCorrelationFromHeader(headers http.Header) (ReviewCorrelation, error) {
	var values []string
	for name, rows := range headers {
		if strings.EqualFold(name, ReviewCorrelationHeader) {
			values = append(values, rows...)
		}
	}
	if len(values) == 0 {
		return unattributedReviewCorrelation(), nil
	}
	if len(values) != 1 || len(values[0]) == 0 || len(values[0]) > maxReviewCorrelationHeaderBytes {
		return ReviewCorrelation{}, ErrReviewCorrelation
	}
	value, err := records.DecodeCorrelation([]byte(values[0]))
	if err != nil {
		return ReviewCorrelation{}, ErrReviewCorrelation
	}
	return value, nil
}

// SetReviewCorrelation validates before changing the caller's request headers.
func SetReviewCorrelation(headers http.Header, value ReviewCorrelation) error {
	if headers == nil || value.Validate() != nil {
		return ErrReviewCorrelation
	}
	wire, err := json.Marshal(value)
	if err != nil || len(wire) > maxReviewCorrelationHeaderBytes {
		return ErrReviewCorrelation
	}
	for name := range headers {
		if strings.EqualFold(name, ReviewCorrelationHeader) {
			delete(headers, name)
		}
	}
	headers.Set(ReviewCorrelationHeader, string(wire))
	return nil
}

// WithReviewCorrelation validates a correlation and attaches it to the context of the call it describes.
func WithReviewCorrelation(ctx context.Context, value ReviewCorrelation) (context.Context, error) {
	if ctx == nil || value.Validate() != nil {
		return nil, ErrReviewCorrelation
	}
	return context.WithValue(ctx, reviewCorrelationKey{}, value), nil
}

// ReviewCorrelationFromContext returns the correlation attached to the context, or its zero value.
func ReviewCorrelationFromContext(ctx context.Context) ReviewCorrelation {
	if ctx != nil {
		if value, ok := ctx.Value(reviewCorrelationKey{}).(ReviewCorrelation); ok {
			return value
		}
	}
	return unattributedReviewCorrelation()
}
func diagnosticCorrelation(value ReviewCorrelation) ReviewCorrelation {
	if value == (ReviewCorrelation{}) {
		return unattributedReviewCorrelation()
	}
	return value
}
