// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"fmt"
	"io"
	"strings"
	"testing"
	"time"
)

func TestDistinctReasoningExtendsPreContentInactivity(t *testing.T) {
	reader, writer := io.Pipe()
	defer reader.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer writer.Close()
		for i := 0; i < 8; i++ {
			if _, err := fmt.Fprintf(writer, "data: {\"choices\":[{\"delta\":{\"reasoning\":\"new step %d\"}}]}\n\n", i); err != nil {
				return
			}
			time.Sleep(80 * time.Millisecond)
		}
		fmt.Fprint(writer, "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"}}]}\n\ndata: [DONE]\n\n")
	}()
	limits := DefaultTimeouts()
	limits.NoContentProgress = 300 * time.Millisecond
	limits.IdleChunk = 2 * time.Second
	var output strings.Builder
	stats := &StreamStats{}
	_, err := copyUpstreamStreamTraced(reader, &output, nil, limits, nil, ResolvedProfile{}, stats)
	reader.Close()
	<-done
	if err != nil {
		t.Fatalf("distinct reasoning was terminated before content: %v", err)
	}
	if !strings.Contains(output.String(), "answer") || stats.ContentDeltas != 1 {
		t.Fatalf("real content did not commit: %+v", stats)
	}
}

func TestGatewayHardDeadlineIsOptionalByDefault(t *testing.T) {
	if got := DefaultTimeouts().TotalCallDeadline; got != 0 {
		t.Fatalf("default hard deadline remains %s", got)
	}
}
