// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

// cmd/validate-models validates routing policy against provider catalogs and
// writes a digest-bound report for gateway launch.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/ayode-institute/blesbok/modelrouter"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "validate-models: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("validate-models", flag.ContinueOnError)
	configPath := flags.String("config", "agents.json", "path to the policy configuration (cwd-relative, then repository-root-relative)")
	reportPath := flags.String("report", ".build/model-validation-report.json", "path to the validation report to write (empty disables it)")
	snapshotPath := flags.String("snapshot", defaultSnapshotPath(), "catalog snapshot used by offline validation")
	writeSnapshotPath := flags.String("write-snapshot", "", "write a fresh catalog snapshot to this path and exit")
	offline := flags.Bool("offline", false, "validate against the committed catalog snapshot instead of the live catalogs")
	jsonOutput := flags.Bool("json", false, "print the report as JSON on stdout")
	timeout := flags.Duration("timeout", 30*time.Second, "overall catalog fetch budget")
	if err := flags.Parse(args); err != nil {
		return err
	}

	// A pre-existing report must not survive ANY failure of this run. Every error path below — a bad configuration, a role
	// set error, or a catalog fetch that cannot complete at all — would otherwise
	// leave the EARLIER report on disk, carrying the same configuration digest a
	// launcher binds to, so a launch would accept stale catalog evidence
	// precisely when a fresh validation could not finish. Removing it up front
	// means the only report a launcher can find is one this run produced.
	if *reportPath != "" {
		if err := os.Remove(*reportPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("cannot remove the pre-existing validation report %q before validating: %w", *reportPath, err)
		}
	}

	mode := modelrouter.ModeLive
	if *offline || os.Getenv("MODEL_CATALOG_MODE") == modelrouter.ModeOffline {
		if inCI() {
			return fmt.Errorf("offline catalog validation is refused in CI (%s); CI validates the live catalogs", ciMarkersDescription())
		}
		mode = modelrouter.ModeOffline
	}

	resolvedConfig, err := resolvePath(*configPath)
	if err != nil {
		return err
	}
	cfg, err := modelrouter.LoadFile(resolvedConfig)
	if err != nil {
		return err
	}

	now := time.Now().UTC()
	var catalogs map[string]*modelrouter.ProviderCatalog
	switch mode {
	case modelrouter.ModeLive:
		options := modelrouter.DefaultFetchOptions()
		options.OverallTimeout = *timeout
		catalogs, err = modelrouter.FetchCatalogs(context.Background(), cfg, options)
		if err != nil {
			return err
		}
		if *writeSnapshotPath != "" {
			if err := modelrouter.WriteSnapshot(*writeSnapshotPath, catalogs, now); err != nil {
				return err
			}
			fmt.Fprintf(os.Stderr, "validate-models: wrote catalog snapshot %s\n", *writeSnapshotPath)
		}
	case modelrouter.ModeOffline:
		// The offline override is always loud: an offline report is refused at
		// launch unless the operator sets the same override.
		fmt.Fprintf(os.Stderr, "WARNING: running under offline catalog validation report (%s)\n", *snapshotPath)
		catalogs, err = modelrouter.LoadSnapshot(*snapshotPath)
		if err != nil {
			return err
		}
	default:
		return fmt.Errorf("unsupported catalog mode %q", mode)
	}

	report := modelrouter.BuildReport(cfg, catalogs, mode, now)
	diagnostics := modelrouter.ValidateCatalogs(cfg, catalogs, now)
	for _, diagnostic := range diagnostics {
		report.Diagnostics = append(report.Diagnostics, diagnostic.String())
	}
	// FAIL CLOSED: a report is published ONLY for a
	// clean validation. A launcher accepts a live report whose configuration
	// digest matches without re-deriving the diagnostics, so publishing one on
	// a failed run would leave a launch-acceptable artifact behind — and a
	// STALE report from an earlier successful run is just as dangerous, so a
	// failed run REMOVES it rather than leaving it in place.
	if len(diagnostics) == 0 {
		if *reportPath != "" {
			if err := report.Write(*reportPath); err != nil {
				return err
			}
		}
	} else if *reportPath != "" {
		if removeErr := os.Remove(*reportPath); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			fmt.Fprintf(os.Stderr, "validate-models: WARNING: could not remove the failed run's stale validation report %s: %v\n", *reportPath, removeErr)
		}
	}
	if *jsonOutput {
		encoded, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			return err
		}
		fmt.Println(string(encoded))
	}
	if len(diagnostics) != 0 {
		for _, diagnostic := range diagnostics {
			fmt.Fprintln(os.Stderr, diagnostic.String())
		}
		return fmt.Errorf("%d catalog compatibility failure(s); the configuration is not shippable", len(diagnostics))
	}
	fmt.Fprintf(os.Stderr, "validate-models: %s mode, %d models across %d provider(s), configuration %s\n",
		mode, len(report.Models), len(report.Providers), report.ConfigSHA256)
	return nil
}

// ciMarkers lists every environment variable that means "this process is
// running in CI". An offline catalog validation report must never
// be produced in CI: CI validates the LIVE catalogs, and the offline mode is
// the documented local-outage override only. This list is the single source of
// truth for BOTH the refusal and every test, so the detection list and the
// refusal's evidence can never disagree, and no test can neutralize a marker
// the validator does not honour.
var ciMarkers = []string{"CI", "GITHUB_ACTIONS"}

// inCI marks the environments where an offline report must never be produced.
func inCI() bool {
	for _, marker := range ciMarkers {
		if os.Getenv(marker) != "" {
			return true
		}
	}
	return false
}

// ciMarkersDescription renders every declared marker's CURRENT value in the
// NAME="value" shape the refusal has always printed. It is derived from
// ciMarkers and os.Getenv at call time, never a hardcoded string, so the
// evidence always matches what inCI() actually honoured.
func ciMarkersDescription() string {
	rendered := make([]string, 0, len(ciMarkers))
	for _, marker := range ciMarkers {
		rendered = append(rendered, fmt.Sprintf("%s=%q", marker, os.Getenv(marker)))
	}
	return strings.Join(rendered, " ")
}

// defaultSnapshotPath is relative to the current working directory. Pass
// -snapshot explicitly when running outside the repository root.
func defaultSnapshotPath() string {
	return filepath.Join("modelrouter", "testdata", "catalog-snapshot.json")
}

// resolvePath applies the documented -config rule: cwd-relative first, then
// repository-root-relative, else a refusal naming BOTH attempted paths.
func resolvePath(path string) (string, error) {
	if filepath.IsAbs(path) {
		if _, err := os.Stat(path); err == nil {
			return path, nil
		}
		return "", fmt.Errorf("configuration %q does not exist", path)
	}
	cwdAttempt, cwdErr := filepath.Abs(path)
	if cwdErr == nil {
		if _, err := os.Stat(cwdAttempt); err == nil {
			return cwdAttempt, nil
		}
	}
	root, rootErr := repositoryRoot()
	if rootErr == nil {
		rootAttempt := filepath.Join(root, path)
		if _, err := os.Stat(rootAttempt); err == nil {
			return rootAttempt, nil
		}
		return "", fmt.Errorf("configuration %q not found at %q or at the repository root %q", path, cwdAttempt, rootAttempt)
	}
	return "", fmt.Errorf("configuration %q not found at %q and the repository root could not be resolved: %v", path, cwdAttempt, rootErr)
}

func repositoryRoot() (string, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	command := exec.Command("git", "-C", cwd, "rev-parse", "--show-toplevel")
	command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_TERMINAL_PROMPT=0")
	output, err := command.Output()
	if err != nil {
		return "", errors.New("git rev-parse --show-toplevel failed")
	}
	root := strings.TrimSpace(string(output))
	if root == "" {
		return "", errors.New("git rev-parse --show-toplevel returned an empty path")
	}
	return root, nil
}
