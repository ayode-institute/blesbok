// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package modelrouter

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestNoGitHubIntegration keeps Blesbok a provider router. GitHub reads,
// identities, tokens and review posting belong to the projects that own them; a
// change that adds them here must fail this guard rather than quietly coupling
// the gateway to GitHub.
func TestNoGitHubIntegration(t *testing.T) {
	patterns := []*regexp.Regexp{
		regexp.MustCompile(`api\.github\.com`),
		regexp.MustCompile(`exec\.Command(Context)?\([^)]*"gh"`),
		regexp.MustCompile(`\bGHAuthToken\b`),
		regexp.MustCompile(`\bGitHubUser\b`),
		regexp.MustCompile(`github_review_(post|confirm)`),
	}
	root := ".."
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			switch entry.Name() {
			case ".git", ".artifacts", "bin":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			return nil
		}
		body, readErr := os.ReadFile(path)
		if readErr != nil {
			return readErr
		}
		text := string(body)
		for _, pattern := range patterns {
			if pattern.MatchString(text) {
				rel, _ := filepath.Rel(root, path)
				t.Errorf("%s contains GitHub integration matching %s", rel, pattern)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
