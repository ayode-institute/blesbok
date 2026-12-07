// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package runstore

import (
	"errors"
	"strings"
	"testing"
)

const (
	fixtureRun   = "20261206T020552Z-d78d0331d2612d23"
	fixtureLeaf  = "/mnt/sassaby/blesbok/00/00/00/01/blesbok-00000001"
	fixtureMount = "/mnt/sassaby"
)

// The default state root contains `.local`:
// `${XDG_STATE_HOME:-$HOME/.local/state}/blesbok/sassaby`. A character grammar that
// refused a dot-leading component refused this, which is the default. It must be accepted.
func TestCheckMountRootAcceptsTheDefaultDotLeadingRoot(t *testing.T) {
	for _, root := range []string{
		"/home/u/.local/state/blesbok/sassaby",
		"/mnt/sassaby",
		"/srv/a.b.c/state/sassaby",
	} {
		if err := CheckMountRoot(root, fixtureLeaf, fixtureRun); err != nil {
			t.Fatalf("root %q refused: %v", root, err)
		}
	}
}

// Absolute and clean are the destination's own conditions, and the only path rules that
// survive from the withdrawn grammar.
func TestCheckMountRootRefusesWhatTheDestinationRefuses(t *testing.T) {
	cases := map[string]string{
		"relative": "./sassaby",
		"unclean":  "/mnt/./sassaby",
		"empty":    "",
	}
	for label, root := range cases {
		if err := CheckMountRoot(root, fixtureLeaf, fixtureRun); err == nil {
			t.Fatalf("%s root %q was accepted", label, root)
		}
	}
}

// A collection component in a declared location is a projection target however it was
// meant, and a component equal to this run's id is the run tree.
func TestCheckMountRootRefusesACollectionOrRunComponent(t *testing.T) {
	if err := CheckMountRoot("/mnt/@provider/sassaby", fixtureLeaf, fixtureRun); err == nil {
		t.Fatal("a root carrying an @-prefixed component was accepted")
	} else if !errors.Is(err, ErrAgentLogLocation) || !strings.Contains(err.Error(), "@provider") {
		t.Fatalf("refusal does not name the component: %v", err)
	}
	if err := CheckMountRoot("/mnt/"+fixtureRun+"/sassaby", fixtureLeaf, fixtureRun); err == nil {
		t.Fatal("a root carrying the run id was accepted")
	} else if !strings.Contains(err.Error(), "run id") {
		t.Fatalf("refusal does not name the run id: %v", err)
	}
}

// The root is one level above the leaf, so a leaf-shaped final component means the caller
// passed the leaf where the root belongs.
func TestCheckMountRootRefusesALeafShapedFinalComponent(t *testing.T) {
	if err := CheckMountRoot("/mnt/blesbok-20240101", fixtureLeaf, fixtureRun); err == nil {
		t.Fatal("a leaf-shaped root was accepted")
	}
	// A different project's leaf name is not this leaf's leaf name.
	if err := CheckMountRoot("/mnt/other-20240101", fixtureLeaf, fixtureRun); err != nil {
		t.Fatalf("another project's leaf name was refused: %v", err)
	}
}

// The leaf is the address the launcher computes once: project, four shards, project-8digits.
func TestCheckLeafAcceptsTheCanonicalShape(t *testing.T) {
	project, err := CheckLeaf(fixtureLeaf)
	if err != nil {
		t.Fatalf("canonical leaf refused: %v", err)
	}
	if project != "blesbok" {
		t.Fatalf("project = %q, want blesbok", project)
	}
}

func TestCheckLeafRefusesWhatIsNotALeaf(t *testing.T) {
	cases := map[string]string{
		"relative":        "blesbok/00/00/00/01/blesbok-00000001",
		"unclean":         "/mnt/sassaby/blesbok/00/00/00/01/../01/blesbok-00000001",
		"short":           "/mnt/sassaby/blesbok/00/00/01/blesbok-00000001",
		"non-numeric":     "/mnt/sassaby/blesbok/aa/00/00/01/blesbok-00000001",
		"wrong name":      "/mnt/sassaby/blesbok/00/00/00/01/other-00000001",
		"short padding":   "/mnt/sassaby/blesbok/00/00/00/01/blesbok-0000001",
		"collection name": "/mnt/sassaby/@provider/00/00/00/01/@provider-00000001",
	}
	for label, leaf := range cases {
		if _, err := CheckLeaf(leaf); err == nil {
			t.Fatalf("%s leaf %q was accepted", label, leaf)
		}
	}
}

// The run id is a property of the run, so only the pair can be judged: a leaf that carries
// the run id as a non-final component is the run tree wearing a leaf's shape.
func TestCheckDeclaredLocationsRefusesTheRunIDInEitherMember(t *testing.T) {
	// A leaf whose PROJECT is the run id is well-shaped, and is still the run tree.
	runLeaf := "/mnt/sassaby/" + fixtureRun + "/00/00/00/01/" + fixtureRun + "-00000001"
	if _, err := CheckDeclaredLocations(fixtureMount, runLeaf, fixtureRun); err == nil {
		t.Fatal("a leaf carrying the run id was accepted")
	} else if !strings.Contains(err.Error(), "run id") {
		t.Fatalf("refusal does not name the run id: %v", err)
	}
	project, err := CheckDeclaredLocations(fixtureMount, fixtureLeaf, fixtureRun)
	if err != nil {
		t.Fatalf("a clean pair was refused: %v", err)
	}
	if project != "blesbok" {
		t.Fatalf("project = %q", project)
	}
}
