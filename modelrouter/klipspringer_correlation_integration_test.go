// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// This opt-in cross-repository proof executes the canonical in-process plugin
// against a real Blesbok HTTP handler and loopback fake upstream providers.
func TestKlipspringerPluginCorrelationIntegration(t *testing.T) {
	plugin := os.Getenv("KLIP_PLUGIN_FILE")
	if plugin == "" {
		t.Skip("set KLIP_PLUGIN_FILE to the selected Klipspringer plugin")
	}
	plugin, err := filepath.Abs(plugin)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var records []map[string]any
	completed := make(chan struct{}, 4)
	recorder := &PayloadRecorder{Dir: t.TempDir(), EventSink: func(_ string, v any) error {
		b, e := json.Marshal(v)
		if e != nil {
			return e
		}
		var row map[string]any
		if e = json.Unmarshal(b, &row); e != nil {
			return e
		}
		mu.Lock()
		records = append(records, row)
		mu.Unlock()
		if row["outcome"] != nil {
			completed <- struct{}{}
		}
		return nil
	}}
	f := newRouterFixture(t, WithAttemptRecorder(recorder.AppendAttemptRecord))
	server, err := NewServer(f.cfg, f.router, testGatewayToken)
	if err != nil {
		t.Fatal(err)
	}
	server.SetTrace(recorder)
	gateway := httptest.NewServer(server.Handler())
	defer gateway.Close()
	script := filepath.Join(t.TempDir(), "bridge.mjs")
	if err = os.WriteFile(script, []byte(pluginCorrelationBridge), 0600); err != nil {
		t.Fatal(err)
	}
	command := exec.Command("node", script, plugin, gateway.URL, testGatewayToken)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("canonical plugin bridge: %v: %s", err, output)
	}
	var captured []struct {
		Kind string `json:"kind"`
		Data struct {
			CallID      string            `json:"callID"`
			RequestID   string            `json:"blesbokRequestID"`
			Correlation ReviewCorrelation `json:"correlation"`
		} `json:"data"`
	}
	if err = json.Unmarshal(output, &captured); err != nil {
		t.Fatalf("capture parse: %v: %s", err, output)
	}
	requests, responses := map[string]ReviewCorrelation{}, map[string]string{}
	for _, event := range captured {
		if event.Kind == "model.http.request" {
			requests[event.Data.CallID] = event.Data.Correlation
		}
		if event.Kind == "model.http.response" {
			if event.Data.RequestID == "" {
				t.Fatal("missing Blesbok request ID")
			}
			responses[event.Data.RequestID] = event.Data.CallID
			if requests[event.Data.CallID] != event.Data.Correlation {
				t.Fatal("request/response correlation changed")
			}
		}
	}
	if len(requests) != 2 || len(responses) != 2 {
		t.Fatalf("want two unique joined calls: requests=%d responses=%d", len(requests), len(responses))
	}
	for range 4 {
		select {
		case <-completed:
		case <-time.After(5 * time.Second):
			t.Fatal("call evidence did not complete")
		}
	}
	mu.Lock()
	snapshot := append([]map[string]any(nil), records...)
	mu.Unlock()
	matched := map[string]int{}
	for _, row := range snapshot {
		reqID, ok := row["req_id"].(string)
		if !ok || row["outcome"] == nil {
			continue
		}
		callID, ok := responses[reqID]
		if !ok {
			t.Fatal("unjoined Blesbok record", reqID)
		}
		b, _ := json.Marshal(row["correlation"])
		var c ReviewCorrelation
		if json.Unmarshal(b, &c) != nil || c != requests[callID] {
			t.Fatalf("cross-component correlation mismatch: %s", b)
		}
		matched[reqID]++
	}
	for id := range responses {
		if matched[id] != 2 {
			t.Errorf("want attempt and terminal for %s, got %d", id, matched[id])
		}
	}
}

const pluginCorrelationBridge = `
import {pathToFileURL} from 'node:url';
const [pluginPath, gateway, token] = process.argv.slice(2);
const plugin = (await import(pathToFileURL(pluginPath))).default;
process.env.KLIP_COLLECTOR_URL = 'http://collector.fixture';
process.env.KLIP_COLLECTOR_TOKEN = 'synthetic';
process.env.KLIP_GATEWAY_URL = gateway;
process.env.KLIP_REVIEW_ID = 'review-integration';
process.env.KLIP_REVIEW_SEGMENT_ID = 'segment-integration';
const realFetch = globalThis.fetch, captured = [];
globalThis.fetch = async (url, options) => {
  if (String(url).startsWith('http://collector.fixture/')) {
    captured.push(JSON.parse(options.body)); return {status:202};
  }
  return realFetch(url, options);
};
const hooks = {}, context = {location:{directory:'/fixture'}};
for (const name of ['session','tool','shell','permission','aisdk']) {
  context[name] = {hook: async (name, fn) => {hooks[name]=fn;}};
}
context.tool.transform = async fn => fn({list:()=>[],update(){}});
context.agent = {transform:async fn=>fn({list:()=>[],update(){}})};
context.provider = {transform:async fn=>fn({list:()=>[],remove(){}})};
const cleanup = await plugin.setup(context);
for(let index=0;index<2;index++) {
  const input={sessionID:'session-fixture',kind:'primary',request:new Request(gateway+'/v1/chat/completions',
    {method:'POST',headers:{Authorization:'Bearer '+token,'Content-Type':'application/json'},
     body:JSON.stringify({model:'orchestrator/deepseek-flash-max',messages:[]})})};
  await hooks['http.request'](input);
  const response=await realFetch(input.request);
  if(response.status!==200)throw new Error('Blesbok rejected plugin request: '+response.status);
  await hooks['http.response']({...input,response});
  await response.text();
}
await cleanup();
process.stdout.write(JSON.stringify(captured));
`
