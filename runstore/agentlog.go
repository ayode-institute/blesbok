// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package runstore

import (
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
)

// The agent log's two declared locations are checked ONCE at startup, together, against
// this run's own id. They are not checked again at write time: a writer that has to
// re-derive an address is a writer that can disagree with the launcher, and the whole point
// of handing the leaf over is that it cannot.
//
// The rules are the ones the reviewed design fixed:
//
//   - both members are ABSOLUTE and CLEAN — the same condition the run destination already
//     demands (destination.go's `check`), so a relative or unclean path is refused before
//     anything is written;
//   - neither carries an `@`-prefixed component. `@` names a collection; a member that
//     looks like a collection is a projection target however it was meant;
//   - neither carries a component equal to THIS RUN's id. The id is the one string every
//     leaf-level writer already knows, so an exemption that could hide "write into the run
//     tree" is the exemption the path predicate exists to forbid;
//   - the root's final component is not leaf-shaped for the leaf's project. A root that
//     ends in `<project>-<8 digits>` is one level too deep: the leaf is built beneath it.
//
// What is deliberately NOT a rule: a character grammar. An earlier revision required every
// component to match `^[A-Za-z0-9][A-Za-z0-9._-]*$`, which refused the DEFAULT state root —
// `${XDG_STATE_HOME:-$HOME/.local/state}/blesbok/sassaby` contains `.local` — while the
// destination rule it claimed to mirror only asks for absolute and clean. A dot-leading
// component is a normal path component and is accepted.

// ErrAgentLogLocation classifies a refused declared location, so a caller can report the
// refusal without inspecting the message.
var ErrAgentLogLocation = fmt.Errorf("agent-log: declared location refused")

var (
	shardDigits = regexp.MustCompile(`^[0-9]{2}$`)
	leafFinal   = regexp.MustCompile(`-[0-9]{8}$`)
)

// CheckLeaf validates one issue leaf: `<project>/<dd>/<dd>/<dd>/<dd>/<project>-<8 digits>`.
// It returns the project name, which the root check needs.
func CheckLeaf(leaf string) (string, error) {
	if !filepath.IsAbs(leaf) {
		return "", fmt.Errorf("%w: leaf %q must be absolute", ErrAgentLogLocation, leaf)
	}
	if filepath.Clean(leaf) != leaf {
		return "", fmt.Errorf("%w: leaf %q must be clean", ErrAgentLogLocation, leaf)
	}
	parts := strings.Split(strings.TrimPrefix(leaf, string(filepath.Separator)), string(filepath.Separator))
	if len(parts) < 6 {
		return "", fmt.Errorf("%w: leaf %q must end in project/four shards/name",
			ErrAgentLogLocation, leaf)
	}
	// The leaf lives UNDER the mount root, so its shape is the LAST six components;
	// the components above them are the root's and are checked as the root.
	tail := parts[len(parts)-6:]
	project, name := tail[0], tail[5]
	for _, shard := range tail[1:5] {
		if !shardDigits.MatchString(shard) {
			return "", fmt.Errorf("%w: leaf %q has a non-numeric shard %q", ErrAgentLogLocation, leaf, shard)
		}
	}
	if !strings.HasPrefix(name, project+"-") || !leafFinal.MatchString(name) {
		return "", fmt.Errorf("%w: leaf %q must end in %q", ErrAgentLogLocation, leaf, project+"-<8 digits>")
	}
	if strings.Contains(project, "@") {
		return "", fmt.Errorf("%w: leaf project %q names a collection", ErrAgentLogLocation, project)
	}
	return project, nil
}

// CheckMountRoot validates the Sassaby mount root against the leaf's project and this run's
// id. `leaf` is passed only so the project-bound final component can be recognised; the root
// itself carries no leaf.
func CheckMountRoot(root, leaf, runID string) error {
	if !filepath.IsAbs(root) {
		return fmt.Errorf("%w: mount root %q must be absolute", ErrAgentLogLocation, root)
	}
	if filepath.Clean(root) != root {
		return fmt.Errorf("%w: mount root %q must be clean", ErrAgentLogLocation, root)
	}
	project := ""
	if leaf != "" {
		name, err := CheckLeaf(leaf)
		if err != nil {
			return err
		}
		project = name
	}
	for _, component := range strings.Split(root, string(filepath.Separator)) {
		if component == "" || component == "." {
			continue
		}
		if strings.HasPrefix(component, "@") {
			return fmt.Errorf("%w: mount root %q carries the collection component %q",
				ErrAgentLogLocation, root, component)
		}
		if runID != "" && component == runID {
			return fmt.Errorf("%w: declared location contains the run id (%q in root %q)",
				ErrAgentLogLocation, runID, root)
		}
	}
	// The root must not itself be a leaf: `<project>-<8 digits>` as its final component
	// means the caller passed a leaf-shaped path one level too deep.
	final := filepath.Base(root)
	if project != "" && strings.HasPrefix(final, project+"-") && leafFinal.MatchString(final) {
		return fmt.Errorf("%w: mount root %q ends in a leaf name for project %q",
			ErrAgentLogLocation, root, project)
	}
	return nil
}

// CheckDeclaredLocations validates both members together, which is the only way the run-id
// clause can be decided: the id is a property of the run, not of either path.
func CheckDeclaredLocations(root, leaf, runID string) (string, error) {
	project, err := CheckLeaf(leaf)
	if err != nil {
		return "", err
	}
	if err := CheckMountRoot(root, leaf, runID); err != nil {
		return "", err
	}
	if runID != "" {
		for _, component := range strings.Split(strings.TrimPrefix(leaf, string(filepath.Separator)), string(filepath.Separator)) {
			if component == runID {
				return "", fmt.Errorf("%w: declared location contains the run id (%q in leaf %q)",
					ErrAgentLogLocation, runID, leaf)
			}
		}
	}
	return project, nil
}
