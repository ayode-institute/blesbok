// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ayode-institute/blesbok/modelrouter"
)

func writeSyntheticProc(t *testing.T, root string, pid int, ticks string, state string, boot string) {
	t.Helper()
	dirPath := filepath.Join(root, itoa(pid))
	if err := os.MkdirAll(dirPath, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "sys", "kernel", "random"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "sys", "kernel", "random", "boot_id"), []byte(boot+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	fields := []string{state, "1", "1", "1", "0", "-1", "4194304"}
	for len(fields) < 20 {
		fields = append(fields, "0")
	}
	fields[19] = ticks
	stat := "1234 (parent comm) " + strings.Join(fields, " ") + "\n"
	if err := os.WriteFile(filepath.Join(dirPath, "stat"), []byte(stat), 0o600); err != nil {
		t.Fatal(err)
	}
}

func itoa(value int) string {
	if value == 0 {
		return "0"
	}
	var digits []byte
	for value > 0 {
		digits = append([]byte{byte('0' + value%10)}, digits...)
		value /= 10
	}
	return string(digits)
}

func TestParentGoneComparesProcessIdentityNotPIDExistence(t *testing.T) {
	proc := t.TempDir()
	const pid = 4242
	const boot = "boot-a"
	writeSyntheticProc(t, proc, pid, "55", "S", boot)
	parent, err := modelrouter.ReadProducerIdentity(proc, pid)
	if err != nil {
		t.Fatalf("read parent: %v", err)
	}
	if parentGone(proc, parent) {
		t.Fatal("live parent with matching identity was reported gone")
	}
	// Same PID, different start ticks: a recycled process is not the launcher.
	changed := parent
	changed.StartTicks++
	if !parentGone(proc, changed) {
		t.Fatal("recycled PID with changed start ticks was treated as the launcher")
	}
	// Same PID and ticks, different boot id.
	otherBoot := parent
	otherBoot.BootID = "boot-b"
	if !parentGone(proc, otherBoot) {
		t.Fatal("identity from another boot was treated as the launcher")
	}
	// An exited but unreaped parent is a zombie, not a live launcher.
	writeSyntheticProc(t, proc, pid, "55", "Z", boot)
	if !parentGone(proc, parent) {
		t.Fatal("zombie parent was reported alive")
	}
	// A vanished process is gone.
	writeSyntheticProc(t, proc, pid, "55", "S", boot)
	if err := os.RemoveAll(filepath.Join(proc, itoa(pid))); err != nil {
		t.Fatal(err)
	}
	if !parentGone(proc, parent) {
		t.Fatal("vanished parent was reported alive")
	}
}

func TestWatchParentCancelsOnIdentityChangeAndNotWhileMatching(t *testing.T) {
	proc := t.TempDir()
	const pid = 5151
	const boot = "boot-c"
	writeSyntheticProc(t, proc, pid, "77", "S", boot)
	parent, err := modelrouter.ReadProducerIdentity(proc, pid)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopped := make(chan struct{})
	go watchParentEvery(ctx, func() { close(stopped); cancel() }, parent, proc, 10*time.Millisecond)
	select {
	case <-stopped:
		t.Fatal("watch cancelled while the launcher identity still matched")
	case <-time.After(50 * time.Millisecond):
	}
	writeSyntheticProc(t, proc, pid, "78", "S", boot)
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("watch did not cancel after the parent identity changed")
	}
}
