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
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/ayode-institute/blesbok/modelrouter"
	"github.com/ayode-institute/blesbok/records"
	"github.com/ayode-institute/blesbok/runstore"
)

// Verify the permanent identity through the kernel mount, including field selectors and replay.
func TestSassabyPermanentProcessIdentity(t *testing.T) {
	binary := os.Getenv("SASSABY_TEST_BINARY")
	if binary == "" {
		t.Skip("set SASSABY_TEST_BINARY for real FUSE integration")
	}
	root := durableTempDir(t)
	mount, source := filepath.Join(root, "sassaby"), filepath.Join(root, "backing")
	for _, p := range []string{mount, source} {
		if e := os.Mkdir(p, 0700); e != nil {
			t.Fatal(e)
		}
	}
	cmd := exec.Command(binary, "mount", mount, "--source", source)
	if e := cmd.Start(); e != nil {
		t.Fatal(e)
	}
	defer func() { _ = exec.Command("fusermount3", "-u", mount).Run(); _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	ready := false
	for i := 0; i < 100; i++ {
		var st syscall.Statfs_t
		if syscall.Statfs(mount, &st) == nil && st.Type == 0x65735546 {
			ready = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !ready {
		t.Fatal("temporary Sassaby mount did not start")
	}
	cfg, e := modelrouter.LoadFile("../../agents.json")
	if e != nil {
		t.Fatal(e)
	}
	a, e := openAudit(serveOptions{config: cfg, stateRoot: root, instructions: "../../examples/instructions/manifest.json"}, testToken)
	if e != nil {
		t.Fatal(e)
	}
	defer a.store.Close()
	if e = a.store.ProjectionError(); e != nil {
		t.Fatal(e)
	}
	target := filepath.Join(mount, a.store.Run)
	read := func(p string) []byte {
		t.Helper()
		data, e := os.ReadFile(p)
		if e != nil {
			t.Fatal(e)
		}
		return data
	}
	original := read(filepath.Join(target, "@manifest"))
	projected, err := records.Decode(bytes.SplitN(original, []byte{'\n'}, 2)[0])
	if err != nil || projected.CaptureEvent == nil {
		t.Fatal("missing shared manifest reference", err)
	}
	ref := projected.CaptureEvent.Artifact
	grant, err := os.OpenRoot(a.store.Dir)
	if err != nil {
		t.Fatal(err)
	}
	defer grant.Close()
	machine, err := os.ReadFile("/etc/machine-id")
	if err != nil {
		t.Fatal(err)
	}
	host, err := records.HostID(string(machine))
	if err != nil {
		t.Fatal(err)
	}
	verified := (records.Verifier{Host: host, Roots: []*os.Root{grant}}).Verify(context.Background(), ref)
	if verified.Err != nil || verified.Status != "verified" {
		t.Fatal("unverified process identity reference", verified)
	}
	sourceFile, err := os.Open(ref.Path)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(io.NewSectionReader(sourceFile, ref.Offset, ref.Length))
	sourceFile.Close()
	if err != nil {
		t.Fatal(err)
	}
	var row struct {
		Data struct {
			PID   int    `json:"pid"`
			Ticks uint64 `json:"ticksSinceBoot"`
			Boot  string `json:"bootId"`
		} `json:"data"`
	}
	if e = json.Unmarshal(raw, &row); e != nil {
		t.Fatal(e)
	}
	process, e := modelrouter.ReadProducerIdentity("/proc", os.Getpid())
	if e != nil {
		t.Fatal(e)
	}
	if row.Data.PID != process.PID || row.Data.Ticks != process.StartTicks || row.Data.Boot != process.BootID {
		t.Fatalf("wrong projected identity: %+v", row.Data)
	}
	pathField := read(filepath.Join(target, "@manifest[0][\"captureEvent\"].artifact.path"))
	var projectedPath string
	if err = json.Unmarshal(bytes.SplitN(pathField, []byte{'\n'}, 2)[0], &projectedPath); err != nil || projectedPath != ref.Path {
		t.Fatal("reference path selector differs", err)
	}
	if e = a.store.Close(); e != nil {
		t.Fatal(e)
	}
	if e = runstore.Replay(a.store.Dir, runstore.SassabyReplayDestination(mount)); e != nil {
		t.Fatal(e)
	}
	if !bytes.Equal(original, read(filepath.Join(target, "@manifest"))) {
		t.Fatal("replay changed process identity")
	}
}
