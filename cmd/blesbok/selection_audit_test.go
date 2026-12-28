// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ayode-institute/blesbok/modelrouter"
	"github.com/ayode-institute/blesbok/runstore"
)

type selectionTestPrices struct{}

func (selectionTestPrices) Price(_ context.Context, provider modelrouter.ProviderConfig, _ string) (modelrouter.Price, error) {
	if strings.Contains(provider.BaseURL, "openrouter") {
		return modelrouter.Price{InputPerMillion: 0.25, OutputPerMillion: 8}, nil
	}
	return modelrouter.Price{InputPerMillion: 3, OutputPerMillion: 15}, nil
}

// A gateway observer event must be preserved in the raw journal's selection
// collection with the weighed choices and current prices, so the reason for a
// model choice is recoverable from the run evidence.
func TestSelectionAuditIsPersistedInTheRunJournal(t *testing.T) {
	t.Setenv("MODELROUTER_NO_SERVICE_BROKER", "1")
	t.Setenv("AI_GATEWAY_API_KEY", "synthetic-vercel-key")
	t.Setenv("OPENROUTER_API_KEY", "synthetic-openrouter-key")
	doc := strings.Replace(testPolicy, `"orchestrator": {"selection": "preferred"`, `"orchestrator": {"selection": "price"`, 1)
	if doc == testPolicy {
		t.Fatal("price fixture did not change the test policy")
	}
	cfg, err := modelrouter.Parse([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Agents["orchestrator"].Selection != "price" {
		t.Fatalf("orchestrator selection = %q", cfg.Agents["orchestrator"].Selection)
	}
	audit := testAudit(t)
	router := modelrouter.NewRouter(cfg, modelrouter.WithPriceSource(selectionTestPrices{}), modelrouter.WithObserver(audit.record))
	order, skipped, err := router.OrderContext(context.Background(), "orchestrator")
	if err != nil {
		t.Fatalf("order: %v", err)
	}
	if len(skipped) != 0 || len(order) != 2 || order[0].Provider != "openrouter" {
		t.Fatalf("order = %#v skipped = %#v; want openrouter first", order, skipped)
	}

	var selection *runstore.Event
	segments, err := filepath.Glob(filepath.Join(audit.store.Dir, "journal", "*.jsonl"))
	if err != nil || len(segments) == 0 {
		t.Fatalf("journal segments missing: %v", err)
	}
	for _, segment := range segments {
		data, err := os.ReadFile(segment)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range bytes.Split(data, []byte("\n")) {
			if len(bytes.TrimSpace(line)) == 0 {
				continue
			}
			var event runstore.Event
			if err := json.Unmarshal(line, &event); err != nil {
				t.Fatalf("journal row: %v", err)
			}
			if event.Collection == "selection" {
				copy := event
				selection = &copy
				break
			}
		}
	}
	if selection == nil {
		t.Fatal("run journal has no selection audit row")
	}
	var recorded modelrouter.SelectionAudit
	if err := json.Unmarshal(selection.Data, &recorded); err != nil {
		t.Fatalf("selection row payload: %v\n%s", err, selection.Data)
	}
	if recorded.Role != "orchestrator" || recorded.Selection != "price" ||
		recorded.Chosen != "openrouter/deepseek-flash-max" ||
		recorded.PriceLookup != modelrouter.SelectionPriceLookupPerformed {
		t.Fatalf("recorded selection = %#v", recorded)
	}
	if len(recorded.Choices) != 2 {
		t.Fatalf("recorded choices = %#v", recorded.Choices)
	}
	if recorded.Choices[0].Provider != "vercel" || recorded.Choices[0].Rank != 2 ||
		recorded.Choices[0].Price == nil || recorded.Choices[0].Price.InputPerMillion != 3 {
		t.Fatalf("vercel choice = %#v", recorded.Choices[0])
	}
	if recorded.Choices[1].Provider != "openrouter" || recorded.Choices[1].Rank != 1 || !recorded.Choices[1].Selected ||
		recorded.Choices[1].Price == nil || recorded.Choices[1].Price.InputPerMillion != 0.25 ||
		recorded.Choices[1].Price.OutputPerMillion != 8 {
		t.Fatalf("openrouter choice = %#v", recorded.Choices[1])
	}
}
