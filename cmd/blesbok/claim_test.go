// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

import (
	"context"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ayode-institute/kudu"
)

// claimTable is one live Kudu table in the in-memory backend.
type claimTable struct {
	data    []byte
	version uint64
}

// claimBackend is a kudu.Backend over memory. The agent-log tests need real Kudu
// lock semantics — contention, reclaim, verify — without a FUSE mount.
type claimBackend struct {
	mu     sync.Mutex
	tables map[string]*claimTable
	dirs   map[string]bool
}

func newClaimBackend() *claimBackend {
	return &claimBackend{tables: map[string]*claimTable{}, dirs: map[string]bool{}}
}

func (b *claimBackend) ReadTable(path string) ([]byte, string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	table, ok := b.tables[path]
	if !ok {
		return nil, "", kudu.ErrNotFound
	}
	return append([]byte(nil), table.data...), fmt.Sprintf("v%d", table.version), nil
}

func (b *claimBackend) CAS(path, expected string, data []byte) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	table, ok := b.tables[path]
	if expected == "" {
		if ok {
			return "", kudu.ErrStale
		}
		table = &claimTable{}
		b.tables[path] = table
	} else if !ok || fmt.Sprintf("v%d", table.version) != expected {
		return "", kudu.ErrStale
	}
	table.data = append([]byte(nil), data...)
	table.version++
	return fmt.Sprintf("v%d", table.version), nil
}

func (b *claimBackend) Create(path string, data []byte) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.tables[path]; ok {
		return "", fmt.Errorf("%w: exists", kudu.ErrAlreadyInitialized)
	}
	table := &claimTable{data: append([]byte(nil), data...), version: 1}
	b.tables[path] = table
	return "v1", nil
}

func (b *claimBackend) AppendRow(path string, row []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	table, ok := b.tables[path]
	if !ok {
		table = &claimTable{}
		b.tables[path] = table
	}
	table.data = append(table.data, row...)
	table.data = append(table.data, '\n')
	table.version++
	return nil
}

func (b *claimBackend) List(dir string) ([]string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	prefix := strings.TrimSuffix(dir, "/") + "/"
	names := make([]string, 0)
	for name := range b.tables {
		if strings.HasPrefix(name, prefix) {
			rest := strings.TrimPrefix(name, prefix)
			if !strings.Contains(rest, "/") {
				names = append(names, rest)
			}
		}
	}
	sort.Strings(names)
	return names, nil
}

func (b *claimBackend) Remove(path string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.tables[path]; !ok {
		return kudu.ErrNotFound
	}
	delete(b.tables, path)
	return nil
}

func (b *claimBackend) Mkdir(path string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.dirs[path] {
		return fs.ErrExist
	}
	b.dirs[path] = true
	return nil
}

// testClaimClient is the real Kudu client over memory. Tests that open a second
// instance share it, so the lock contention is real rather than mocked.
func testClaimClient(t *testing.T) *kudu.Client {
	t.Helper()
	client := kudu.New(newClaimBackend(), kudu.Options{
		Now:        time.Now,
		Service:    "blesbok-test",
		MaxRetries: 5,
		RetryDelay: time.Millisecond,
	})
	if _, err := client.Init(context.Background()); err != nil {
		t.Fatalf("init claim store: %v", err)
	}
	return client
}
