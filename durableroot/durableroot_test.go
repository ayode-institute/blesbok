// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

// These tests verify persistent state-root resolution and physical-path safety.
package durableroot

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// envMap turns a map into the getenv seam.
func envMap(values map[string]string) func(string) string {
	return func(key string) string { return values[key] }
}

// TestResolveDurablePathIsUnderXDGStateRoot is the property the issue exists
// for: a durable path resolves under the XDG state root, NOT under /tmp.
func TestResolveDurablePathIsUnderXDGStateRoot(t *testing.T) {
	root := Resolve(envMap(map[string]string{
		"XDG_STATE_HOME": "/home/u/state",
		"HOME":           "/home/u",
	}))
	if !root.Resolved() {
		t.Fatalf("Resolve refused a durable environment: %q", root.Refusal)
	}
	want := "/home/u/state/blesbok"
	if root.Path != want {
		t.Fatalf("root = %q; want %q", root.Path, want)
	}
	if IsVolatileStateDir(root.Path) {
		t.Fatalf("resolved root %q IS volatile; a durable path may never be", root.Path)
	}
	if got := root.Join("spawns", "run-1"); got != filepath.Join(want, "spawns", "run-1") {
		t.Fatalf("Join = %q; want a child of %q", got, want)
	}
}

// TestResolvePrecedence pins the three sources in order.
func TestResolvePrecedence(t *testing.T) {
	cases := []struct {
		name       string
		env        map[string]string
		wantPath   string
		wantSource string
	}{
		{
			name:       "override wins over everything",
			env:        map[string]string{EnvVar: "/srv/records", "XDG_STATE_HOME": "/home/u/state", "HOME": "/home/u"},
			wantPath:   "/srv/records",
			wantSource: SourceOverride,
		},
		{
			name:       "the override resolves with HOME and XDG unset",
			env:        map[string]string{EnvVar: "/srv/records"},
			wantPath:   "/srv/records",
			wantSource: SourceOverride,
		},
		{
			name:       "xdg wins over home",
			env:        map[string]string{"XDG_STATE_HOME": "/home/u/state", "HOME": "/home/u"},
			wantPath:   "/home/u/state/blesbok",
			wantSource: SourceXDGStateHome,
		},
		{
			name:       "home is the last resort",
			env:        map[string]string{"HOME": "/home/u"},
			wantPath:   "/home/u/.local/state/blesbok",
			wantSource: SourceHome,
		},
		{
			name:       "an all-whitespace override is unset",
			env:        map[string]string{EnvVar: "   ", "HOME": "/home/u"},
			wantPath:   "/home/u/.local/state/blesbok",
			wantSource: SourceHome,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := Resolve(envMap(tc.env))
			if !got.Resolved() {
				t.Fatalf("refused: %q", got.Refusal)
			}
			if got.Path != tc.wantPath {
				t.Fatalf("path = %q; want %q", got.Path, tc.wantPath)
			}
			if got.Source != tc.wantSource {
				t.Fatalf("source = %q; want %q", got.Source, tc.wantSource)
			}
		})
	}
}

// TestResolveRefusesTmpfsClassRoots is the closed refusal set. Every tmpfs-class
// root is refused and — critically — the refusal carries NO path, so a caller
// that ignores the token cannot write a fabricated record.
func TestResolveRefusesTmpfsClassRoots(t *testing.T) {
	for _, volatile := range []string{"/tmp/x", "/dev/shm/x", "/run/x", "/var/run/x", "/var/tmp/x"} {
		t.Run(volatile, func(t *testing.T) {
			got := Resolve(envMap(map[string]string{EnvVar: volatile}))
			if got.Resolved() {
				t.Fatalf("%q resolved; want a refusal", volatile)
			}
			if got.Refusal != RefusalVolatileRoot {
				t.Fatalf("refusal = %q; want %q", got.Refusal, RefusalVolatileRoot)
			}
			if got.Path != "" {
				t.Fatalf("a refused root carried path %q; want EMPTY", got.Path)
			}
			if joined := got.Join("spawns", "run-1"); joined != "" {
				t.Fatalf("Join on a refused root = %q; want EMPTY", joined)
			}
		})
	}
}

// TestResolveRefusesUnusableRoots covers the rest of the closed set.
func TestResolveRefusesUnusableRoots(t *testing.T) {
	cases := []struct {
		name    string
		env     map[string]string
		refusal string
	}{
		{name: "no state root", env: map[string]string{}, refusal: RefusalNoStateRoot},
		{name: "relative override", env: map[string]string{EnvVar: "records"}, refusal: RefusalRelativeRoot},
		{name: "relative xdg", env: map[string]string{"XDG_STATE_HOME": "state"}, refusal: RefusalRelativeRoot},
		{name: "relative home", env: map[string]string{"HOME": "."}, refusal: RefusalRelativeRoot},
		{
			name:    "embedded newline",
			env:     map[string]string{EnvVar: "/srv/records\nchild"},
			refusal: RefusalMalformedRoot,
		},
		{
			name:    "checkout-local artifacts",
			env:     map[string]string{EnvVar: "/home/u/project/.artifacts/records"},
			refusal: RefusalCheckoutLocal,
		},
		{
			name:    "xdg under tmpfs",
			env:     map[string]string{"XDG_STATE_HOME": "/tmp/state"},
			refusal: RefusalVolatileRoot,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := Resolve(envMap(tc.env))
			if got.Resolved() {
				t.Fatalf("resolved %q; want refusal %q", got.Path, tc.refusal)
			}
			if got.Refusal != tc.refusal {
				t.Fatalf("refusal = %q; want %q", got.Refusal, tc.refusal)
			}
		})
	}
}

// TestResolveBoundaryIsNotAPrefixMatch is the non-vacuity control: without it
// the volatile refusal would pass by matching any "/tmp" prefix, so /tmpfoo
// would be wrongly refused.
func TestResolveBoundaryIsNotAPrefixMatch(t *testing.T) {
	for _, durable := range []string{"/tmpfoo/records", "/srv/my.artifacts/records"} {
		t.Run(durable, func(t *testing.T) {
			got := Resolve(envMap(map[string]string{EnvVar: durable}))
			if !got.Resolved() {
				t.Fatalf("%q refused as %q; want it accepted", durable, got.Refusal)
			}
		})
	}
}

// TestValidateIsTheSingleRule pins Validate, which the registry uses on paths it
// did not resolve itself (symlinked sources, per-source paths).
func TestValidateIsTheSingleRule(t *testing.T) {
	if got := Validate("/home/u/.local/state/blesbok"); got != "" {
		t.Fatalf("Validate(durable) = %q; want empty", got)
	}
	if got := Validate("/tmp/x"); got != RefusalVolatileRoot {
		t.Fatalf("Validate(/tmp/x) = %q; want %q", got, RefusalVolatileRoot)
	}
	if got := Validate("relative"); got != RefusalRelativeRoot {
		t.Fatalf("Validate(relative) = %q; want %q", got, RefusalRelativeRoot)
	}
}

// TestVolatileGateIsTheFilesystemNotThePathname is the discriminating leg for
// the static prefix set alone would accept a tmpfs
// mounted anywhere else, so this test finds a real tmpfs mount whose path
// matches NO static entry and requires both IsVolatileStateDir and Validate to
// refuse it. /dev (and devtmpfs generally) carries TMPFS_MAGIC while matching no
// static prefix, which is what makes the leg non-vacuous on a Linux host; on a
// host with no such mount the leg reports itself as skipped rather than passing
// silently.
func TestVolatileGateIsTheFilesystemNotThePathname(t *testing.T) {
	static := []string{"/tmp", "/dev/shm", "/run", "/var/run", "/var/tmp"}
	fixture := ""
	for _, candidate := range []string{"/dev", "/dev/pts", "/sys/fs/cgroup", "/proc"} {
		if st, err := os.Stat(candidate); err != nil || !st.IsDir() {
			continue
		}
		underStatic := false
		for _, prefix := range static {
			if candidate == prefix || strings.HasPrefix(candidate, prefix+"/") {
				underStatic = true
				break
			}
		}
		if underStatic || !isTmpfsMount(candidate) {
			continue
		}
		fixture = candidate
		break
	}
	if fixture == "" {
		t.Skip("no tmpfs mount outside the static prefix set on this host; the filesystem-type gate cannot be discriminated here")
	}
	if !IsVolatileStateDir(fixture) {
		t.Fatalf("IsVolatileStateDir(%q) = false; the mount is tmpfs, so the filesystem-type gate was bypassed", fixture)
	}
	if got := Validate(fixture + "/state"); got != RefusalVolatileRoot {
		t.Fatalf("Validate(%q) = %q; want %q", fixture+"/state", got, RefusalVolatileRoot)
	}
}

// TestResolvePhysicalPathMatchesTheFilesystem is the discriminating leg for
// a symlink followed by `..` must be resolved the way the
// kernel resolves it, not the way a lexical cleaner does.
//
//	<base>/alias/../run with alias -> <base>/deep/sub
//	    filepath.Clean: <base>/run (a different directory)
//	    this function: <base>/deep/run (where the write actually lands)
func TestResolvePhysicalPathMatchesTheFilesystem(t *testing.T) {
	base := t.TempDir()
	if err := os.MkdirAll(filepath.Join(base, "deep", "sub"), 0o700); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(base, "alias")
	if err := os.Symlink(filepath.Join(base, "deep", "sub"), alias); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"symlink plus dotdot", alias + "/../run", filepath.Join(base, "deep", "run")},
		{"symlink plus dotdot plus missing tail", alias + "/../a/b", filepath.Join(base, "deep", "a", "b")},
		{"plain dotdot with no symlink", filepath.Join(base, "sub") + "/../run", filepath.Join(base, "run")},
		{"missing component then dotdot", filepath.Join(base, "nope") + "/../run", filepath.Join(base, "run")},
		{"dotdot at the root stays at the root", "/../run", "/run"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ResolvePhysicalPath(tc.in); got != tc.want {
				t.Fatalf("ResolvePhysicalPath(%q) = %q; want %q", tc.in, got, tc.want)
			}
		})
	}
}

// TestValidateRejectsSymlinkDotDotDestinations pins the rule at the level that
// matters for a writer: the destination must be durable even when the SPELLING is
// durable-looking, and vice versa. Each leg's lexical spelling is on the opposite
// side of the verdict from its destination, so a rule that had regressed to
// lexical-only cleaning would fail these.
func TestValidateRejectsSymlinkDotDotDestinations(t *testing.T) {
	home, err := os.UserHomeDir()
	if err != nil {
		t.Skipf("no home directory for symlink fixtures: %v", err)
	}
	base, err := os.MkdirTemp(home, ".durableroot-physical-")
	if err != nil {
		t.Skipf("no writable non-volatile home for symlink fixtures: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })
	if Validate(base) != "" {
		t.Skipf("home %q is not a durable base for the fixture", base)
	}

	tmpfs := ""
	for _, candidate := range []string{"/dev/shm", "/tmp", "/run"} {
		st, err := os.Stat(candidate)
		if err != nil || !st.IsDir() || !isTmpfsMount(candidate) {
			continue
		}
		dir, err := os.MkdirTemp(candidate, "durableroot-physical-")
		if err != nil {
			continue
		}
		t.Cleanup(func() { _ = os.RemoveAll(dir) })
		tmpfs = dir
		break
	}

	durableTarget := filepath.Join(base, "durable-deep", "sub")
	checkoutTarget := filepath.Join(base, "checkout", ".artifacts", "sub")
	for _, dir := range []string{durableTarget, checkoutTarget} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	durableAlias := filepath.Join(base, "durable-alias")
	checkoutAlias := filepath.Join(base, "checkout-alias")
	if err := os.Symlink(durableTarget, durableAlias); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(checkoutTarget, checkoutAlias); err != nil {
		t.Fatal(err)
	}

	// A durable spelling whose destination is durable stays accepted, and the
	// resolved destination is the durable one (the non-vacuity control: this leg
	// proves the `..` resolution is not a blanket refusal of dotdot paths).
	if got := Validate(durableAlias + "/../records"); got != "" {
		t.Fatalf("Validate(durable symlink+.. ) = %q; want empty", got)
	}
	if got, want := ResolvePhysicalPath(durableAlias+"/../records"),
		filepath.Join(base, "durable-deep", "records"); got != want {
		t.Fatalf("resolved destination = %q; want %q", got, want)
	}

	// A durable spelling whose destination is checkout-local.
	coPath := checkoutAlias + "/../records"
	if got := Validate(coPath); got != RefusalCheckoutLocal {
		t.Fatalf("Validate(%q) = %q; want %q", coPath, got, RefusalCheckoutLocal)
	}

	if tmpfs == "" {
		t.Skip("no writable tmpfs fixture on this host; the symlink-plus-.. tmpfs leg cannot be discriminated")
	}
	tmpfsAlias := filepath.Join(base, "tmpfs-alias")
	if err := os.Symlink(tmpfs, tmpfsAlias); err != nil {
		t.Fatal(err)
	}
	// The LEXICAL spelling of this path is `<base>/records` — durable — while the
	// destination is the tmpfs fixture, so this is the leg a lexical cleaner fails.
	tmpfsPath := tmpfsAlias + "/../records"
	if got := Validate(tmpfsPath); got != RefusalVolatileRoot {
		t.Fatalf("Validate(%q) = %q; want %q (destination %q)", tmpfsPath, got, RefusalVolatileRoot,
			ResolvePhysicalPath(tmpfsPath))
	}
	if !IsVolatileStateDir(tmpfsPath) {
		t.Fatalf("IsVolatileStateDir(%q) = false; its destination is tmpfs", tmpfsPath)
	}
}

// TestRefusalsIsClosed guards the vocabulary consumers branch on.
func TestRefusalsIsClosed(t *testing.T) {
	got := Refusals()
	want := []string{
		RefusalNoStateRoot,
		RefusalRelativeRoot,
		RefusalVolatileRoot,
		RefusalCheckoutLocal,
		RefusalMalformedRoot,
	}
	if len(got) != len(want) {
		t.Fatalf("Refusals() has %d tokens; want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("Refusals()[%d] = %q; want %q", i, got[i], want[i])
		}
	}
}
