// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

// Package durableroot resolves persistent Blesbok state. BLESBOK_STATE_ROOT
// overrides ${XDG_STATE_HOME:-$HOME/.local/state}/blesbok. Relative paths,
// volatile filesystems and checkout-local.artifacts directories are refused.
// Symlinks are resolved before assessing whether a destination is durable.
package durableroot

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// EnvVar is the explicit operator override for the canonical durable root. It
// wins over every other source, and it is VALIDATED: an override pointing at
// tmpfs, a relative path, or a checkout-local `.artifacts` path is refused
// rather than honoured.
const EnvVar = "BLESBOK_STATE_ROOT"

// Resolution sources, reported so a registry or an operator can name WHICH
// input produced the root rather than guessing.
const (
	SourceOverride     = "override"
	SourceXDGStateHome = "xdg-state-home"
	SourceHome         = "home"
	SourceUnresolved   = "unresolved"
)

// The closed refusal set. Each token is stable and machine-readable; a consumer
// branches on the token, never on a human sentence.
const (
	// RefusalNoStateRoot — HOME and XDG_STATE_HOME are both unset/empty, so
	// there is no state root to resolve at all.
	RefusalNoStateRoot = "no-state-root"
	// RefusalRelativeRoot — the resolved root is not absolute.
	RefusalRelativeRoot = "relative-root"
	// RefusalVolatileRoot — the resolved root is a tmpfs-class path, so a
	// record there does not survive a reboot.
	RefusalVolatileRoot = "volatile-root"
	// RefusalCheckoutLocal — the resolved root lies inside a `/.artifacts/`
	// segment. A durable copy there is deleted with the checkout.
	RefusalCheckoutLocal = "checkout-local"
	// RefusalMalformedRoot — a configured value contains an embedded newline
	// or carriage return.
	RefusalMalformedRoot = "malformed-root"
)

// Refusals returns the closed refusal vocabulary in stable order.
func Refusals() []string {
	return []string{
		RefusalNoStateRoot,
		RefusalRelativeRoot,
		RefusalVolatileRoot,
		RefusalCheckoutLocal,
		RefusalMalformedRoot,
	}
}

// Root is one resolution attempt. Path is populated ONLY when Refusal is
// empty: on a refusal the path stays empty rather than a fabricated join under
// an unusable root.
type Root struct {
	Path    string
	Source  string
	Refusal string
}

// Resolved reports whether this root may be used by a writer.
func (r Root) Resolved() bool {
	return r.Refusal == "" && r.Path != ""
}

// Join returns filepath.Join(r.Path, elem...) when the root is resolved, and ""
// otherwise. A caller must treat "" as "do not write".
func (r Root) Join(elem ...string) string {
	if !r.Resolved() {
		return ""
	}
	parts := append([]string{r.Path}, elem...)
	return filepath.Join(parts...)
}

// Resolve resolves and validates the canonical durable root. An empty value is
// treated exactly like an unset one. The result is CLEANED lexically, so a
// trailing slash or a redundant separator never changes the answer.
//
// Validation is PHYSICAL (Validate → ResolvePhysicalPath), so the cleaned Path
// returned here is itself a validated destination: Rule 2481's requirement is that
// the value a writer uses has been checked, and IsVolatileStateDir stats both the
// cleaned spelling and the resolved one.
func Resolve(getenv func(string) string) Root {
	if getenv == nil {
		getenv = os.Getenv
	}
	override := strings.TrimSpace(getenv(EnvVar))
	xdgStateHome := strings.TrimSpace(getenv("XDG_STATE_HOME"))
	home := strings.TrimSpace(getenv("HOME"))

	var root, source string
	switch {
	case override != "":
		root, source = override, SourceOverride
	case xdgStateHome != "":
		root = filepath.Join(xdgStateHome, "blesbok")
		source = SourceXDGStateHome
	case home != "":
		root = filepath.Join(home, ".local", "state", "blesbok")
		source = SourceHome
	default:
		return Root{Source: SourceUnresolved, Refusal: RefusalNoStateRoot}
	}

	// The ORIGINAL value is validated, never a pre-cleaned one: a `..` after a
	// symlink makes the cleaned spelling a different directory from the one a write
	// reaches. IsVolatileStateDir/IsCheckoutLocalStatePath
	// resolve physically and examine the spelling that is RETURNED here as well, so
	// printing the cleaned path below stays a validated destination.
	if refusal := Validate(root); refusal != "" {
		// The path is deliberately NOT carried on a refusal: rendering a
		// fabricated `/tmp/...` path is what makes an unusable root look
		// usable.
		return Root{Source: source, Refusal: refusal}
	}
	return Root{Path: filepath.Clean(root), Source: source}
}

// ResolveStateRoot resolves the OPENCODE STATE root the shared-server credential
// document lives under:
//
//	${XDG_STATE_HOME:-$HOME/.local/state}
//
// It is deliberately a DIFFERENT leaf from the agent-records root: the
// records-specific override (EnvVar) does NOT apply here, because
// `opencode/service.json` is written by the OpenCode server, not by this
// repository. It is the same RULE, though: the value is validated by Validate
// (physical resolution included), and a refusal returns NO path — never a `/tmp`
// fallback. A caller that needs the credential document joins
// `opencode/service.json` under the returned root and owns no precedence table of
// its own.
func ResolveStateRoot(getenv func(string) string) Root {
	if getenv == nil {
		getenv = os.Getenv
	}
	xdgStateHome := strings.TrimSpace(getenv("XDG_STATE_HOME"))
	home := strings.TrimSpace(getenv("HOME"))
	var root, source string
	switch {
	case xdgStateHome != "":
		root, source = xdgStateHome, SourceXDGStateHome
	case home != "":
		root, source = filepath.Join(home, ".local", "state"), SourceHome
	default:
		return Root{Source: SourceUnresolved, Refusal: RefusalNoStateRoot}
	}
	if refusal := Validate(root); refusal != "" {
		return Root{Source: source, Refusal: refusal}
	}
	return Root{Path: filepath.Clean(root), Source: source}
}

// Validate returns the refusal token for an unusable durable path, or "" when
// the path is acceptable. Checks run in a fixed order so the answer is stable:
// malformed, relative, tmpfs-class, checkout-local.
//
// The path must be passed AS THE CALLER HOLDS IT, never pre-cleaned: this
// function resolves it physically itself (ResolvePhysicalPath), and a
// `filepath.Clean` at a call site destroys the very information that resolution
// needs — `/disk/alias/../run` cleans to a durable-looking `/disk/run` while the
// write actually lands wherever `alias` points.
func Validate(path string) string {
	if strings.ContainsAny(path, "\r\n") {
		return RefusalMalformedRoot
	}
	if !filepath.IsAbs(path) {
		return RefusalRelativeRoot
	}
	if IsVolatileStateDir(path) {
		return RefusalVolatileRoot
	}
	if IsCheckoutLocalStatePath(path) {
		return RefusalCheckoutLocal
	}
	return ""
}

// IsVolatileStateDir reports whether the directory a write to dir would land on
// is a tmpfs-class mount this repository never trusts a durable record to
// survive a reboot on. Two destination spellings are examined, and EITHER probe
// refuses:
//
// - the lexically cleaned spelling and the physically RESOLVED destination
// (ResolvePhysicalPath), against the static set (/tmp, /dev/shm, /run,
// /var/run, /var/tmp), matched on a PATH BOUNDARY so `/tmpfoo` is NOT
// volatile. It mirrors
// tools/shared/reporthistory/publication/atomicjson.go's isVolatileStateDir
// and keeps /var/tmp refused even on a host where that mount is disk-backed
// (the one place a "temporary" record can sit for days and still be wiped);
// - the FILESYSTEM each of those spellings resolves onto (statfs on the nearest
// existing ancestor), so a tmpfs mounted anywhere else — a bind mount under
// $HOME, a container mount, /dev — is refused too.
// states the gate is the filesystem, not the pathname spelling; ruling 2481
// adds that it must be the filesystem of the RESOLVED path, because a symlink
// followed by `..` makes the spelling and the destination two different
// directories. Both spellings are probed because each can be the one a caller
// keeps: with HOME=/tmp/u and `x -> /data/u`, `/tmp/u/x/../state` resolves to
// a durable `/data/u/state` while its cleaned spelling is tmpfs.
//
// The shell twin's stat -f probe is pinned to this one by the parity test.
func IsVolatileStateDir(dir string) bool {
	abs := dir
	if !filepath.IsAbs(abs) {
		if resolved, err := filepath.Abs(abs); err == nil {
			abs = resolved
		}
	}
	cleaned := filepath.Clean(abs)
	physical := ResolvePhysicalPath(abs)
	for _, candidate := range []string{cleaned, physical} {
		for _, volatile := range []string{"/tmp", "/dev/shm", "/run", "/var/run", "/var/tmp"} {
			if candidate == volatile || strings.HasPrefix(candidate, volatile+string(os.PathSeparator)) {
				return true
			}
		}
	}
	if isTmpfsMount(physical) {
		return true
	}
	return physical != cleaned && isTmpfsMount(cleaned)
}

// tmpfsMagic is the Linux statfs f_type for a tmpfs mount (TMPFS_MAGIC). GNU
// `stat -f -c %T` renders the same value as "tmpfs" — the token the shell twin
// compares against — and devtmpfs shares it, which is why /dev is tmpfs-backed
// too.
const tmpfsMagic = 0x01021994

// isTmpfsMount reports whether the filesystem the path RESOLVES onto is tmpfs.
// The probe runs against the nearest EXISTING ancestor, because every launcher
// here creates its run directory itself and a not-yet-created path must be
// classified by the mount it will land on; statfs follows symlinks, so an alias
// whose existing prefix lives on tmpfs is classified as tmpfs. A path that
// cannot be probed at all is NOT reported as tmpfs — the static set above is the
// floor, and this probe only ever adds a refusal.
func isTmpfsMount(path string) bool {
	probe := filepath.Clean(path)
	for {
		var st syscall.Statfs_t
		if err := syscall.Statfs(probe, &st); err == nil {
			return uint32(st.Type) == tmpfsMagic
		}
		parent := filepath.Dir(probe)
		if parent == probe {
			return false
		}
		probe = parent
	}
}

// resolveExistingPath resolves symlinks in the longest existing prefix and
// appends any not-yet-created suffix. Canonical roots often do not exist before
// the first write, but an existing HOME/XDG ancestor may itself alias tmpfs.
//
// Deprecated for rule decisions: it CLEANS the path lexically first, which is
// exactly the information ResolvePhysicalPath needs (`/link/../x` must follow
// `link` before applying `..`). Kept because a lexical-prefix answer is still the
// right one for display, but the durability rule uses ResolvePhysicalPath.
func ResolveExistingPath(path string) string {
	abs, err := filepath.Abs(path)
	if err != nil {
		abs = path
	}
	abs = filepath.Clean(abs)
	probe := abs
	var suffix []string
	for {
		resolved, err := filepath.EvalSymlinks(probe)
		if err == nil {
			for i := len(suffix) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, suffix[i])
			}
			return filepath.Clean(resolved)
		}
		if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOTDIR) {
			return abs
		}
		parent := filepath.Dir(probe)
		if parent == probe {
			return abs
		}
		suffix = append(suffix, filepath.Base(probe))
		probe = parent
	}
}

// maxSymlinkHops bounds the symlink chase so a loop yields the best answer found
// rather than spinning forever.
const maxSymlinkHops = 255

// ResolvePhysicalPath resolves path the way the FILESYSTEM resolves it, once, and
// returns the absolute destination.
//
// Components are walked in order. Each existing component is Lstat'ed and, when
// it is a symlink, its target is spliced into the pending list and resolution
// continues from the symlink's directory — so `..` is applied to the directory
// the filesystem has actually reached, not to the spelling. That is the whole
// point:
//
//	/disk/alias/../run with alias -> /mnt/tmpfs/sub
//	    filepath.Clean: /disk/run (durable-looking, and a lie)
//	    this function: /mnt/tmpfs/run (where the write lands)
//
// A missing component cannot be a symlink any more, so the rest of the path is
// appended unchanged — the launchers create their own run directories, which is
// why the not-yet-created tail must still resolve. A `..` after a missing
// component pops that component, matching `realpath -m`.
func ResolvePhysicalPath(path string) string {
	if path == "" {
		return path
	}
	abs := path
	if !filepath.IsAbs(abs) {
		if wd, err := os.Getwd(); err == nil {
			abs = filepath.Join(wd, abs)
		}
	}
	resolved := "/"
	var missing []string
	pending := strings.Split(abs, "/")
	hops := 0
	for len(pending) > 0 {
		component := pending[0]
		pending = pending[1:]
		switch component {
		case "", ".":
			continue
		case "..":
			if len(missing) > 0 {
				missing = missing[:len(missing)-1]
				continue
			}
			resolved = filepath.Dir(resolved)
			continue
		}
		if len(missing) > 0 {
			missing = append(missing, component)
			continue
		}
		candidate := filepath.Join(resolved, component)
		info, err := os.Lstat(candidate)
		if err != nil {
			missing = append(missing, component)
			continue
		}
		if info.Mode()&os.ModeSymlink == 0 {
			resolved = candidate
			continue
		}
		hops++
		target, err := os.Readlink(candidate)
		if err != nil || hops > maxSymlinkHops {
			// Cannot follow it (or the chase is looping): keep the component as a
			// plain name so the caller still gets a deterministic absolute path.
			missing = append(missing, component)
			continue
		}
		if filepath.IsAbs(target) {
			resolved = "/"
		}
		pending = append(strings.Split(target, "/"), pending...)
	}
	out := resolved
	if len(missing) > 0 {
		out = filepath.Join(append([]string{resolved}, missing...)...)
	}
	if out == "" {
		out = "/"
	}
	return out
}

// IsCheckoutLocalStatePath reports whether the lexical or physically resolved
// path lies inside a `.artifacts` segment. The durable copy must never be
// checkout-local: a worktree sweep removes it with the checkout. Both spellings
// are examined because a symlink followed by `..` can put the destination inside
// a checkout while the cleaned spelling does not.
func IsCheckoutLocalStatePath(path string) bool {
	for _, candidate := range []string{filepath.Clean(path), ResolvePhysicalPath(path)} {
		slashed := "/" + strings.TrimPrefix(candidate, "/") + "/"
		if strings.Contains(slashed, "/.artifacts/") {
			return true
		}
	}
	return false
}
