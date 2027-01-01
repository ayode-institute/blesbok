// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package runstore

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"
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

// LeafIssue returns the issue number encoded in a declared leaf's final name.
//
// The leaf is supplied, never computed: this reads the number the address
// already carries, after the same shape check an append performs. It exists so
// the deferred-identity launch can be told the leaf alone and still name the
// issue its rows serve.
func LeafIssue(leaf string) (int64, error) {
	if _, err := CheckLeaf(leaf); err != nil {
		return 0, err
	}
	parts := strings.Split(strings.TrimPrefix(leaf, string(filepath.Separator)), string(filepath.Separator))
	tail := parts[len(parts)-6:]
	name := filepath.Base(leaf)
	suffix := name[len(name)-8:]
	// The four shards and the final name are the same number split two ways. A
	// well-shaped leaf whose halves disagree is not the address function's
	// output, so it is refused rather than read as one of them.
	if strings.Join(tail[1:5], "") != suffix {
		return 0, fmt.Errorf("%w: leaf %q carries shards that disagree with its name", ErrAgentLogLocation, leaf)
	}
	issue, err := strconv.ParseInt(suffix, 10, 64)
	if err != nil || issue <= 0 {
		return 0, fmt.Errorf("%w: leaf %q carries no positive issue number", ErrAgentLogLocation, leaf)
	}
	return issue, nil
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

// ErrAgentLogRow classifies a row the agent log refuses to journal or append, so a
// caller can count the failure (logFailures) without parsing the message.
var ErrAgentLogRow = fmt.Errorf("agent-log: row refused")

// AgentLogCollections are the four collections the agent log owns. They are the
// only collections RecordRaw accepts, and the only ones AppendCollection writes.
// A row in any other collection is a run-tree row and takes the projected path.
var AgentLogCollections = []string{"provider", "liveness", "session", "summary"}

// agentLogCollection reports whether name is one of the agent log's four.
func agentLogCollection(name string) bool {
	for _, collection := range AgentLogCollections {
		if collection == name {
			return true
		}
	}
	return false
}

// reservedRowKeys are the member names a leaf row may not carry: `payload` and
// `large_record` are interpreted by the journal's payload walker at any depth, and
// `srcSeq`/`srcDigest` are the leaf row's provenance, which a caller could forge.
var reservedRowKeys = map[string]bool{"payload": true, "large_record": true}

// provenanceRowKeys are reserved at the top level only: the leaf row carries them
// beside the payload, never inside it.
var provenanceRowKeys = map[string]bool{"srcSeq": true, "srcDigest": true}

// canonicalLeafPayload renders one agent-log row's payload in the ONE byte form the
// leaf is written in: the store's own sanitizer, then the store's own canonical
// re-encoding (compact, key-sorted, number-preserving, HTML-escaped). The returned
// bytes are what the journal records, so sha256 of the journal's `data` member and
// the leaf row's srcDigest can be compared without either side re-encoding.
func canonicalLeafPayload(sanitize Sanitizer, payload []byte) ([]byte, error) {
	if sanitize == nil {
		return nil, fmt.Errorf("%w: no sanitizer", ErrAgentLogRow)
	}
	clean, err := sanitize(payload)
	if err != nil {
		return nil, err
	}
	if !json.Valid(clean) {
		return nil, fmt.Errorf("%w: payload is not JSON", ErrAgentLogRow)
	}
	canonical, err := canonicalTableRow(clean)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrAgentLogRow, err)
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(canonical, &object); err != nil || object == nil {
		return nil, fmt.Errorf("%w: a row must be a JSON object", ErrAgentLogRow)
	}
	for key := range object {
		if provenanceRowKeys[key] {
			return nil, fmt.Errorf("%w: member %q is provenance the leaf row owns", ErrAgentLogRow, key)
		}
	}
	if err := refuseReservedKeys(canonical); err != nil {
		return nil, err
	}
	return canonical, nil
}

// refuseReservedKeys walks the whole document: the journal's payload walker reads
// `payload` and `large_record` recursively, so a nested one is as dangerous as a
// top-level one.
func refuseReservedKeys(canonical []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(canonical))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return fmt.Errorf("%w: %v", ErrAgentLogRow, err)
	}
	var visit func(any) error
	visit = func(value any) error {
		switch typed := value.(type) {
		case []any:
			for _, child := range typed {
				if err := visit(child); err != nil {
					return err
				}
			}
		case map[string]any:
			for key, child := range typed {
				if reservedRowKeys[key] {
					return fmt.Errorf("%w: member %q is reserved at any depth", ErrAgentLogRow, key)
				}
				if err := visit(child); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return visit(value)
}

// BuildLeafRow turns the journaled canonical payload into the row the mount
// receives: the payload's own members plus the provenance that ties it to the
// journal entry. It re-encodes with canonicalTableRow, so the row is already the
// byte form the mount canonicalises to and the append's read-back can compare it.
func BuildLeafRow(canonical []byte, seq uint64) ([]byte, error) {
	if !json.Valid(canonical) {
		return nil, fmt.Errorf("%w: payload is not JSON", ErrAgentLogRow)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(canonical, &fields); err != nil || fields == nil {
		return nil, fmt.Errorf("%w: a row must be a JSON object", ErrAgentLogRow)
	}
	fields["srcSeq"] = json.RawMessage(strconv.FormatUint(seq, 10))
	fields["srcDigest"] = json.RawMessage(strconv.Quote(digest(canonical)))
	encoded, err := json.Marshal(fields)
	if err != nil {
		return nil, err
	}
	return canonicalTableRow(encoded)
}

// AppendCollection appends ONE row to <leaf>/@<collection> through Sassaby's
// `[_count]` selector. Append is the store's job, not the client's: there is no
// read-modify-write, no rotation and no sharding, because a fallback would
// reintroduce exactly the client-side chunking the one-file-per-collection
// invariant forbids.
//
// The row must already be canonical (BuildLeafRow produces it): the mount stores
// what it canonicalises, so a row handed over non-canonical would be unverifiable
// against the bytes that landed. `leaf` is the absolute leaf directory the
// launcher supplied, and it must be a strict descendant of `root`: the two are
// checked together so an append can never land in the run tree.
func AppendCollection(root, leaf, collection string, row []byte) error {
	if err := checkAppendDestination(root, leaf, collection); err != nil {
		return err
	}
	if err := checkCanonicalRow(row); err != nil {
		return err
	}
	_, _, mountErr := mountedSassaby(root)
	mounted := mountErr == nil
	path := filepath.Join(leaf, "@"+collection+"[_count]")
	if err := os.MkdirAll(leaf, 0700); err != nil {
		return fmt.Errorf("%w: %v", ErrAgentLogRow, err)
	}
	f, err := os.OpenFile(path, appendOpenFlags(mounted)|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return fmt.Errorf("%w: open %s: %v", ErrAgentLogRow, path, err)
	}
	line := append(append([]byte(nil), row...), '\n')
	written, writeErr := f.Write(line)
	if writeErr == nil && written != len(line) {
		writeErr = io.ErrShortWrite
	}
	if writeErr == nil {
		writeErr = f.Sync()
	}
	err = errors.Join(writeErr, f.Close())
	if err != nil {
		return fmt.Errorf("%w: append %s: %v", ErrAgentLogRow, path, err)
	}
	if mounted {
		// The mount owns its own durability: the store fsyncs the collection it
		// appended to and the directory it created, and it does NOT support fsync on
		// a directory itself (EOPNOTSUPP). Syncing the leaf path here would fail the
		// append after it had already succeeded.
		return nil
	}
	if err = syncDir(leaf); err != nil {
		return fmt.Errorf("%w: sync %s: %v", ErrAgentLogRow, leaf, err)
	}
	return nil
}

// appendOpenFlags chooses the flags a collection append opens the selector with.
//
// On a Sassaby mount the SELECTOR is the append: the store appends exactly one
// record per write and refuses `O_APPEND` on a selected reference outright, so
// asking for it would be EINVAL. O_TRUNC is what it wants instead, and it has no
// truncating meaning there — the append path ignores it, and asking for it is how
// a writer says "I do not need the current contents in memory".
//
// In an ordinary directory there is no selector semantics to rely on, so O_APPEND
// is what makes a second write a second row. That branch exists for fixtures: the
// mount is the contract, and the real-mount test proves the append.
func appendOpenFlags(mounted bool) int {
	if mounted {
		return os.O_WRONLY | os.O_CREATE | os.O_TRUNC
	}
	return os.O_WRONLY | os.O_CREATE | os.O_APPEND
}

// checkAppendDestination validates the pair an append addresses.
func checkAppendDestination(root, leaf, collection string) error {
	if !agentLogCollection(collection) {
		return fmt.Errorf("%w: collection %q is not an agent-log collection", ErrAgentLogRow, collection)
	}
	if !filepath.IsAbs(root) || filepath.Clean(root) != root {
		return fmt.Errorf("%w: mount root %q must be clean and absolute", ErrAgentLogRow, root)
	}
	if !filepath.IsAbs(leaf) || filepath.Clean(leaf) != leaf {
		return fmt.Errorf("%w: leaf %q must be clean and absolute", ErrAgentLogRow, leaf)
	}
	// The append's contract is the startup check's contract: a leaf that is not
	// this project's `<project>/<dd>/<dd>/<dd>/<dd>/<project>-<8 digits>` directory
	// is refused here too, so a caller that skipped the startup check cannot append
	// into something the ready row would never have declared.
	if _, err := CheckLeaf(leaf); err != nil {
		return err
	}
	if leaf == root || !strings.HasPrefix(leaf, root+string(filepath.Separator)) {
		return fmt.Errorf("%w: leaf %q is not beneath the mount %q", ErrAgentLogRow, leaf, root)
	}
	for _, component := range strings.Split(strings.TrimPrefix(leaf, root), string(filepath.Separator)) {
		if strings.HasPrefix(component, "@") {
			return fmt.Errorf("%w: leaf %q carries the collection component %q", ErrAgentLogRow, leaf, component)
		}
	}
	return nil
}

// checkCanonicalRow refuses a row that is not exactly one canonical JSON object.
func checkCanonicalRow(row []byte) error {
	if len(row) == 0 {
		return fmt.Errorf("%w: empty row", ErrAgentLogRow)
	}
	if !json.Valid(row) {
		return fmt.Errorf("%w: row is not JSON", ErrAgentLogRow)
	}
	if bytes.ContainsAny(row, "\n\r") {
		return fmt.Errorf("%w: row must be one line", ErrAgentLogRow)
	}
	canonical, err := canonicalTableRow(row)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrAgentLogRow, err)
	}
	if !bytes.Equal(canonical, row) {
		return fmt.Errorf("%w: row is not canonical", ErrAgentLogRow)
	}
	return nil
}

// RecordRaw journals one marked, unprojected agent-log row and returns its journal
// sequence and the canonical bytes that were journaled. It shares the append path
// with Record and shares NONE of its projection: no capture row, no derived
// identity, no run-tree collection, no owned table.
func (s *Store) RecordRaw(collection string, payload []byte) (uint64, []byte, error) {
	if !agentLogCollection(collection) {
		return 0, nil, fmt.Errorf("%w: collection %q is not an agent-log collection", ErrAgentLogRow, collection)
	}
	// Canonicalise outside the store lock: sanitising and re-encoding is the
	// expensive part and it touches no store state.
	canonical, err := canonicalLeafPayload(s.sanitize, payload)
	if err != nil {
		return 0, nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, err := s.prepareJournalLocked(collection, canonical, true)
	if err != nil {
		return 0, nil, err
	}
	if err = s.commitJournalLocked(entry); err != nil {
		s.failed = fmt.Errorf("durable journal failed: %w", err)
		return 0, nil, s.failed
	}
	// The row was journaled verbatim as canonical, so the digest a reader computes
	// over the journal's `data` member is the digest the leaf row cites.
	return entry.event.Sequence, canonical, nil
}

// The row schema. Every row carries a version and an instant; the rest is the
// closed member set the plan fixes per kind. Defining the rows as structs is what
// makes the closed set enforceable: a member that is not declared cannot be
// written, so no undeclared path-shaped member can hide in a marked line.
//
// Provenance (srcSeq, srcDigest) is NOT part of these structs: it belongs to the
// leaf row, which BuildLeafRow adds, and to the journal only by reference.

// ClassChars is the per-class character count a row carries.
type ClassChars struct {
	Reasoning int64 `json:"reasoning"`
	Content   int64 `json:"content"`
	ToolArgs  int64 `json:"toolArgs"`
}

// RowHeader is the identity every row carries: version and instant, the
// canonical issue address, the writer's run and host, and the instance the row
// belongs to. The leaf holds several instances, so a row that cannot name its
// own instance and step cannot be attributed; `run` and `host` name the WRITER
// (the Blesbok run for these rows, the Klipspringer run for its projections),
// which is why they are not the instance id repeated.
type RowHeader struct {
	V        int    `json:"v"`
	TS       string `json:"ts"`
	Issue    string `json:"issue"`
	Run      string `json:"run"`
	Host     string `json:"host"`
	Step     string `json:"step"`
	Instance string `json:"instance"`
	Agent    string `json:"agent"`
}

// RowIdentity is what the writer knows once, at startup, to stamp every row.
type RowIdentity struct {
	Issue    string
	Run      string
	Host     string
	Step     string
	Instance string
	Agent    string
}

// NewRowHeader stamps one row at now, in the RFC 3339 UTC form every row uses.
func NewRowHeader(now time.Time, identity RowIdentity) RowHeader {
	return RowHeader{
		V: 1, TS: now.UTC().Format(time.RFC3339Nano),
		Issue: identity.Issue, Run: identity.Run, Host: identity.Host,
		Step: identity.Step, Instance: identity.Instance, Agent: identity.Agent,
	}
}

// Validate refuses a row header that cannot identify its writer or its instance.
// Every row validates its header, so the schema is enforced where the row is
// built rather than where a reader happens to look.
func (header RowHeader) Validate() error {
	if header.V != 1 {
		return fmt.Errorf("%w: row version %d", ErrAgentLogRow, header.V)
	}
	if _, err := time.Parse(time.RFC3339Nano, header.TS); err != nil {
		return fmt.Errorf("%w: row instant %q is not RFC 3339: %v", ErrAgentLogRow, header.TS, err)
	}
	if header.Issue == "" || header.Run == "" || header.Host == "" ||
		header.Step == "" || header.Instance == "" || header.Agent == "" {
		return fmt.Errorf("%w: row header is incomplete", ErrAgentLogRow)
	}
	if _, _, err := ParseIssueRef(header.Issue); err != nil {
		return err
	}
	return nil
}

// issueRefPattern is the canonical `owner/repository#number` form every row's
// `issue` member uses.
var issueRefPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+#[1-9][0-9]*$`)

// ParseIssueRef reads the canonical `owner/repository#number` form and returns
// the repository and the number. The canonical form is what every row carries;
// the leaf only encodes the repository's short name and the number, so a launch
// that names both must be checked for agreement rather than trusted twice.
func ParseIssueRef(ref string) (repository string, number int64, err error) {
	if !issueRefPattern.MatchString(ref) {
		return "", 0, fmt.Errorf("%w: issue %q must be owner/repository#number", ErrAgentLogRow, ref)
	}
	hash := strings.LastIndexByte(ref, '#')
	number, err = strconv.ParseInt(ref[hash+1:], 10, 64)
	if err != nil || number <= 0 {
		return "", 0, fmt.Errorf("%w: issue %q carries no positive number", ErrAgentLogRow, ref)
	}
	return ref[:hash], number, nil
}

// normalizeProject applies the address function's project rule: dots become
// hyphens and the name is lowercased. A canonical issue keeps the repository's
// dots, so the two forms must be normalized before they are compared.
func normalizeProject(name string) string {
	name = strings.ToLower(strings.TrimSpace(name))
	return strings.ReplaceAll(name, ".", "-")
}

// CheckIssueRef proves that the canonical issue a launch declares is the issue
// its leaf addresses. The leaf supplies the project and the number; the owner is
// the one piece it cannot supply, and it comes from the launcher. Two
// disagreement checks are one refusal: a row must not be able to name an issue
// that is not the leaf it was appended to.
func CheckIssueRef(ref, project string, number int64) error {
	repository, parsed, err := ParseIssueRef(ref)
	if err != nil {
		return err
	}
	if parsed != number {
		return fmt.Errorf("%w: issue %q carries #%d but the leaf addresses #%d", ErrAgentLogRow, ref, parsed, number)
	}
	name := repository
	if index := strings.LastIndexByte(repository, '/'); index >= 0 {
		name = repository[index+1:]
	}
	if normalizeProject(name) != normalizeProject(project) {
		return fmt.Errorf("%w: issue %q names repository %q but the leaf's project is %q", ErrAgentLogRow, ref, name, project)
	}
	return nil
}

// TerminalSummary is the authoritative end of a turn: the provider's own terminal
// frame when it sent one, or the gateway's synthetic end and the source that
// produced it.
type TerminalSummary struct {
	Kind     string `json:"kind"`
	Source   string `json:"source"`
	FrameID  string `json:"frameId,omitempty"`
	Provider string `json:"provider,omitempty"`
	Model    string `json:"model,omitempty"`
}

// ProviderAttemptRow records one attempt. Its model, route and effort are the
// RESOLVED values the attempt actually used, which is why the row is written when
// the attempt ends (see D11/A3): they are measurements, not declarations.
// Unreported counts are OMITTED rather than zero-filled: a provider that reported
// nothing is not a provider that reported 0.
type ProviderAttemptRow struct {
	RowHeader
	Kind                string `json:"kind"`
	Attempt             int    `json:"attempt"`
	Provider            string `json:"provider,omitempty"`
	ReqID               string `json:"reqId"`
	Route               string `json:"route"`
	Model               string `json:"model"`
	Profile             string `json:"profile"`
	Effort              string `json:"effort"`
	PromptTokens        *int64 `json:"promptTokens,omitempty"`
	MaxCompletionTokens *int64 `json:"maxCompletionTokens,omitempty"`
}

// ProviderDeltaRow is one delta window. Cumulative is the registry's own
// scope-lifetime count, so the row and /v1/progress cannot disagree.
type ProviderDeltaRow struct {
	RowHeader
	Kind       string     `json:"kind"`
	ReqID      string     `json:"reqId"`
	Class      string     `json:"class"`
	Frames     int        `json:"frames"`
	Chars      int64      `json:"chars"`
	Deduped    int        `json:"deduped"`
	Cumulative ClassChars `json:"cumulative"`
}

// ProviderFinishRow closes one attempt with the per-class total and the terminal.
type ProviderFinishRow struct {
	RowHeader
	Kind     string          `json:"kind"`
	ReqID    string          `json:"reqId"`
	Chars    ClassChars      `json:"chars"`
	Terminal TerminalSummary `json:"terminal"`
}

// SinceStart is the liveness row's read of the instance's progress scope. The
// tool-call and turn counters live here, not beside the identity: they are part
// of "progress since the instance started", and a reader that asks the progress
// rule reads them in one place.
type SinceStart struct {
	ReasoningChars int64 `json:"reasoningChars"`
	ContentChars   int64 `json:"contentChars"`
	ToolArgChars   int64 `json:"toolArgChars"`
	EndedToolCalls *int  `json:"endedToolCalls,omitempty"`
	Turns          int   `json:"turns"`
	Frames         int64 `json:"frames"`
}

// ModelRef is the RESOLVED route an instance is actually using: the provider,
// the provider-side model id, and the reasoning effort. It is absent until the
// first attempt reports it, because a configured route is not a measurement.
type ModelRef struct {
	Provider string `json:"provider"`
	Model    string `json:"model"`
	Effort   string `json:"effort,omitempty"`
}

// MessageSnapshot is the message-level view of the conversation the gateway
// received. Bytes is the serialized messages array; PartsByType is the share of
// it attributable to each class, so the message view and the delta view can be
// compared from the same liveness row.
type MessageSnapshot struct {
	Turns       int   `json:"turns"`
	Bytes       int64 `json:"bytes"`
	PartsByType struct {
		Reasoning int64 `json:"reasoning"`
		Tool      int64 `json:"tool"`
		Text      int64 `json:"text"`
	} `json:"partsByType"`
}

// LivenessRow is one tick of the agent's state. EndedToolCalls is nullable: the
// tool-lifecycle feed is owned outside this repository, and the VERDICT does not
// depend on it, so its absence is stated rather than zero-filled. SessionID,
// Message and Model are observed facts, so they are omitted until the gateway
// has seen them.
type LivenessRow struct {
	RowHeader
	PID       int    `json:"pid,omitempty"`
	SessionID string `json:"sessionId,omitempty"`
	State     string `json:"state"`
	Verdict   string `json:"verdict"`
	// ProgressSeq counts SEMANTIC progress events (completed assistant turns and
	// completed tool calls), never stream deltas or heartbeats. LastProgressAt is
	// the instant of the newest such event; LastActivityAt is the newest model
	// stream activity, kept separate so an analyst can tell a busy stream from
	// real progress.
	ProgressSeq        uint64           `json:"progressSeq"`
	LastProgressAt     string           `json:"lastProgressAt"`
	LastProgressKind   string           `json:"lastProgressKind,omitempty"`
	LastProgressDetail string           `json:"lastProgressDetail,omitempty"`
	LastActivityAt     string           `json:"lastActivityAt,omitempty"`
	StreamSeq          uint64           `json:"streamSeq,omitempty"`
	OpenTool           string           `json:"openTool,omitempty"`
	OpenToolStartedAt  string           `json:"openToolStartedAt,omitempty"`
	SinceStart         SinceStart       `json:"sinceStart"`
	Message            *MessageSnapshot `json:"message,omitempty"`
	Model              *ModelRef        `json:"model,omitempty"`
	IdleMs             int64            `json:"idleMs"`
	SemanticIdleMs     int64            `json:"semanticIdleMs,omitempty"`
	LogFailures        int64            `json:"logFailures"`
}

// StorageRef is the ready row's statement of where the run's evidence lives.
// It is derived at launch from the configured storage root and the leaf's
// project/issue; a launch that names no storage root omits it rather than
// guessing a location. Paths are absolute because every reader addresses them
// from another process.
type StorageRef struct {
	Root        string `json:"root"`
	IssueDir    string `json:"issueDir"`
	RunDir      string `json:"runDir"`
	LogDir      string `json:"logDir"`
	PlansDir    string `json:"plansDir"`
	EvidenceDir string `json:"evidenceDir"`
	StateDir    string `json:"stateDir"`
}

// Validate refuses an incomplete or relative storage block. The root contains
// the issue directory, and every run-scoped directory is beneath it; a block
// that points outside would send a reader to another issue's evidence.
func (ref StorageRef) Validate() error {
	fields := []struct {
		name  string
		value string
	}{
		{"root", ref.Root}, {"issueDir", ref.IssueDir}, {"runDir", ref.RunDir},
		{"logDir", ref.LogDir}, {"plansDir", ref.PlansDir}, {"evidenceDir", ref.EvidenceDir},
		{"stateDir", ref.StateDir},
	}
	for _, field := range fields {
		if field.value == "" || !filepath.IsAbs(field.value) || filepath.Clean(field.value) != field.value {
			return fmt.Errorf("%w: storage %s %q must be clean and absolute", ErrAgentLogRow, field.name, field.value)
		}
	}
	inside := func(parent, child string) bool {
		return child == parent || strings.HasPrefix(child, parent+string(filepath.Separator))
	}
	if !inside(ref.Root, ref.IssueDir) {
		return fmt.Errorf("%w: storage issue directory %q is outside %q", ErrAgentLogRow, ref.IssueDir, ref.Root)
	}
	for _, child := range []struct{ name, value string }{
		{"runDir", ref.RunDir}, {"logDir", ref.LogDir}, {"plansDir", ref.PlansDir},
		{"evidenceDir", ref.EvidenceDir},
	} {
		if !inside(ref.IssueDir, child.value) {
			return fmt.Errorf("%w: storage %s %q is outside %q", ErrAgentLogRow, child.name, child.value, ref.IssueDir)
		}
	}
	// StateDir is the one member a launcher may place per step (for example a
	// disposable state root); it is still required to be absolute and clean above.
	return nil
}

// SessionReadyRow declares what this instance is and where it writes. Leaf and
// SassabyRoot are the only path-shaped members a legacy marked row may carry,
// and both are validated at startup before this row can be built. Storage is the
// v2 alternative: an explicit pointer to the storage-root hierarchy, omitted
// when the launch named no storage root. The instance, agent, step and canonical
// issue are in the header, which every row shares. PID is present only when the
// launch knew it; a deferred launch states it in a later bound row. Covers is
// the umbrella's covered issues, supplied by the launcher; a single-issue
// instance states none.
type SessionReadyRow struct {
	RowHeader
	Kind              string      `json:"kind"`
	PID               int         `json:"pid,omitempty"`
	Leaf              string      `json:"leaf"`
	ReadyFile         string      `json:"readyFile,omitempty"`
	Collections       []string    `json:"collections"`
	Covers            []string    `json:"covers,omitempty"`
	LiveLink          bool        `json:"liveLink"`
	LiveKey           string      `json:"liveKey,omitempty"`
	InstructionDigest string      `json:"instructionDigest"`
	EnvNames          []string    `json:"envNames"`
	SassabyRoot       string      `json:"sassabyRoot"`
	Storage           *StorageRef `json:"storage,omitempty"`
}

// SessionBoundRow states a fact the ready row could not know: the deferred agent
// pid, the native session id, or the resolved model. Rows are append-only, so a
// later bound row restates every fact known at that instant; a reader takes the
// newest row that carries the member it needs.
type SessionBoundRow struct {
	RowHeader
	Kind      string    `json:"kind"`
	LiveKey   string    `json:"liveKey,omitempty"`
	PID       int       `json:"pid,omitempty"`
	SessionID string    `json:"sessionId,omitempty"`
	Model     *ModelRef `json:"model,omitempty"`
}

// SessionStopRow closes the session: how it ended, and how many writes were lost
// while it ran. TreeKilled is the number of processes the launcher reports it
// killed; the gateway does not own the agent tree, so it omits the count rather
// than reporting a false one.
type SessionStopRow struct {
	RowHeader
	Kind        string `json:"kind"`
	LiveKey     string `json:"liveKey,omitempty"`
	Reason      string `json:"reason"`
	ExitCode    int    `json:"exitCode"`
	WallMs      int64  `json:"wallMs"`
	TreeKilled  *int   `json:"treeKilled,omitempty"`
	LogFailures int64  `json:"logFailures"`
}

// TokenTotals are the provider's own token counts since the instance started.
// Each count is optional: a provider that did not measure one leaves that member
// out rather than reporting a zero.
type TokenTotals struct {
	Prompt     *int64 `json:"prompt,omitempty"`
	Cached     *int64 `json:"cached,omitempty"`
	Completion *int64 `json:"completion,omitempty"`
	Reasoning  *int64 `json:"reasoning,omitempty"`
}

// UnpricedUsage is one provider/model's measured attempts with no recorded
// charge, grouped so a reader can price the completion without the journal.
type UnpricedUsage struct {
	Provider   string `json:"provider,omitempty"`
	Model      string `json:"model,omitempty"`
	Prompt     int64  `json:"prompt"`
	Cached     int64  `json:"cached,omitempty"`
	Completion int64  `json:"completion"`
}

// SummaryRow is the live total at a turn boundary: one row per completed turn,
// and `_last` is the running total. It deliberately carries no per-turn detail;
// @provider is where the per-attempt facts live.
type SummaryRow struct {
	RowHeader
	Turns         int   `json:"turns"`
	ModelCalls    int   `json:"modelCalls"`
	ToolCalls     *int  `json:"toolCalls,omitempty"`
	LongestTurnMs int64 `json:"longestTurnMs"`
	LongestGapMs  int64 `json:"longestGapMs"`
	// TokenUsage is the completion's cumulative token totals. The field name is
	// the closed shape the redactor preserves as numeric usage counts; renaming it
	// back to a bare "tokens" key would be redacted as a credential before a
	// reader saw the measurement.
	TokenUsage *TokenTotals `json:"tokenUsage,omitempty"`
	// CostUSD is the sum of the provider-reported charges for this instance, as
	// canonical non-negative decimal text. Absent means no attempt reported one.
	CostUSD *string `json:"costUSD,omitempty"`
	// Unpriced holds the measured attempts whose charge the provider did not
	// report, grouped by provider/model. A reader prices them from the catalog
	// and must not treat a missing price as a zero charge.
	Unpriced []UnpricedUsage `json:"unpriced,omitempty"`
}

// summaryCostPattern is the one canonical form for a charge: a non-negative
// decimal, never an exponent, a sign or a leading zero.
var summaryCostPattern = regexp.MustCompile(`^(0|[1-9][0-9]*)(\.[0-9]+)?$`)

// RowCoverNames are the ready row's declared collections: the four bare
// collection names RecordRaw accepts, without the `@` the mount addresses them
// by. `covers` is a different member: the covered issues of an umbrella.
func RowCoverNames() []string { return append([]string(nil), AgentLogCollections...) }

// The declared state and verdict sets. They are closed on purpose: a verdict
// outside this set is a typo no watchdog would ever read.
var (
	livenessStates   = []string{"starting", "thinking", "tool_input", "tool_run", "idle", "paused", "stopping"}
	livenessVerdicts = []string{"working", "paused", "stalled", "dead"}
)

// Validate refuses a row that contradicts the schema it claims to be.
func (row ProviderAttemptRow) Validate() error {
	if err := row.RowHeader.Validate(); err != nil {
		return err
	}
	if row.Kind != "attempt" {
		return fmt.Errorf("%w: attempt row kind %q", ErrAgentLogRow, row.Kind)
	}
	if row.ReqID == "" {
		return fmt.Errorf("%w: attempt row has no request id", ErrAgentLogRow)
	}
	if row.Attempt < 0 {
		return fmt.Errorf("%w: attempt row has a negative ordinal", ErrAgentLogRow)
	}
	return nil
}

// Validate refuses a row that contradicts the schema it claims to be.
func (row ProviderDeltaRow) Validate() error {
	if err := row.RowHeader.Validate(); err != nil {
		return err
	}
	if row.Kind != "delta" {
		return fmt.Errorf("%w: delta row kind %q", ErrAgentLogRow, row.Kind)
	}
	if row.ReqID == "" {
		return fmt.Errorf("%w: delta row has no request id", ErrAgentLogRow)
	}
	switch row.Class {
	case "reasoning", "content", "tool_args":
	default:
		return fmt.Errorf("%w: delta row class %q", ErrAgentLogRow, row.Class)
	}
	if row.Frames < 0 || row.Chars < 0 || row.Deduped < 0 {
		return fmt.Errorf("%w: delta row has a negative count", ErrAgentLogRow)
	}
	return nil
}

// Validate refuses a row that contradicts the schema it claims to be.
func (row ProviderFinishRow) Validate() error {
	if err := row.RowHeader.Validate(); err != nil {
		return err
	}
	if row.Kind != "finish" {
		return fmt.Errorf("%w: finish row kind %q", ErrAgentLogRow, row.Kind)
	}
	if row.ReqID == "" {
		return fmt.Errorf("%w: finish row has no request id", ErrAgentLogRow)
	}
	if row.Terminal.Kind == "" || row.Terminal.Source == "" {
		return fmt.Errorf("%w: finish row has no terminal", ErrAgentLogRow)
	}
	return nil
}

// Validate refuses a row that contradicts the schema it claims to be.
func (row LivenessRow) Validate() error {
	if err := row.RowHeader.Validate(); err != nil {
		return err
	}
	if !containsString(livenessStates, row.State) {
		return fmt.Errorf("%w: liveness state %q", ErrAgentLogRow, row.State)
	}
	if !containsString(livenessVerdicts, row.Verdict) {
		return fmt.Errorf("%w: liveness verdict %q", ErrAgentLogRow, row.Verdict)
	}
	if row.IdleMs < 0 || row.LogFailures < 0 || row.SinceStart.Turns < 0 || row.SinceStart.Frames < 0 {
		return fmt.Errorf("%w: liveness row has a negative count", ErrAgentLogRow)
	}
	if row.LastProgressAt == "" {
		return fmt.Errorf("%w: liveness row has no last progress instant", ErrAgentLogRow)
	}
	if _, err := time.Parse(time.RFC3339Nano, row.LastProgressAt); err != nil {
		return fmt.Errorf("%w: liveness last progress %q is not RFC 3339", ErrAgentLogRow, row.LastProgressAt)
	}
	for _, field := range []struct{ name, value string }{
		{"lastActivityAt", row.LastActivityAt}, {"openToolStartedAt", row.OpenToolStartedAt},
	} {
		if field.value == "" {
			continue
		}
		if _, err := time.Parse(time.RFC3339Nano, field.value); err != nil {
			return fmt.Errorf("%w: liveness %s %q is not RFC 3339", ErrAgentLogRow, field.name, field.value)
		}
	}
	if row.SemanticIdleMs < 0 {
		return fmt.Errorf("%w: liveness semantic idle must not be negative", ErrAgentLogRow)
	}
	if row.SinceStart.EndedToolCalls != nil && *row.SinceStart.EndedToolCalls < 0 {
		return fmt.Errorf("%w: liveness row has a negative ended tool calls", ErrAgentLogRow)
	}
	if row.Message != nil {
		if row.Message.Turns < 0 || row.Message.Bytes < 0 ||
			row.Message.PartsByType.Reasoning < 0 || row.Message.PartsByType.Tool < 0 || row.Message.PartsByType.Text < 0 {
			return fmt.Errorf("%w: liveness message snapshot has a negative count", ErrAgentLogRow)
		}
	}
	return nil
}

// Validate refuses a ready row whose declared identity is incomplete, and whose
// coverage is not exactly the four agent-log collections.
func (row SessionReadyRow) Validate() error {
	if err := row.RowHeader.Validate(); err != nil {
		return err
	}
	if row.Kind != "ready" {
		return fmt.Errorf("%w: ready row kind %q", ErrAgentLogRow, row.Kind)
	}
	if row.PID < 0 {
		return fmt.Errorf("%w: ready row has a negative pid", ErrAgentLogRow)
	}
	if row.ReadyFile != "" && (!filepath.IsAbs(row.ReadyFile) || filepath.Clean(row.ReadyFile) != row.ReadyFile) {
		return fmt.Errorf("%w: ready file %q must be clean and absolute", ErrAgentLogRow, row.ReadyFile)
	}
	if row.InstructionDigest == "" {
		return fmt.Errorf("%w: ready row is incomplete", ErrAgentLogRow)
	}
	if err := checkAppendDestination(row.SassabyRoot, row.Leaf, "session"); err != nil {
		return err
	}
	if row.Storage != nil {
		if err := row.Storage.Validate(); err != nil {
			return err
		}
	}
	if len(row.Collections) != len(AgentLogCollections) {
		return fmt.Errorf("%w: ready row declares %d collections", ErrAgentLogRow, len(row.Collections))
	}
	for index, name := range AgentLogCollections {
		if row.Collections[index] != name {
			return fmt.Errorf("%w: ready row declares %q where %q belongs", ErrAgentLogRow, row.Collections[index], name)
		}
	}
	seen := map[string]bool{}
	for _, cover := range row.Covers {
		if cover == row.Issue {
			return fmt.Errorf("%w: ready row covers its own issue %q", ErrAgentLogRow, cover)
		}
		if _, _, err := ParseIssueRef(cover); err != nil {
			return err
		}
		if seen[cover] {
			return fmt.Errorf("%w: ready row covers %q twice", ErrAgentLogRow, cover)
		}
		seen[cover] = true
	}
	return nil
}

// Validate refuses a bound row that states nothing or names an incomplete model.
func (row SessionBoundRow) Validate() error {
	if err := row.RowHeader.Validate(); err != nil {
		return err
	}
	if row.Kind != "bound" {
		return fmt.Errorf("%w: bound row kind %q", ErrAgentLogRow, row.Kind)
	}
	if row.PID < 0 {
		return fmt.Errorf("%w: bound row has a negative pid", ErrAgentLogRow)
	}
	if row.PID == 0 && row.SessionID == "" && row.Model == nil {
		return fmt.Errorf("%w: bound row states no deferred fact", ErrAgentLogRow)
	}
	if row.Model != nil && (row.Model.Provider == "" || row.Model.Model == "") {
		return fmt.Errorf("%w: bound row names an incomplete model", ErrAgentLogRow)
	}
	return nil
}

// Validate refuses a stop row that carries no reason.
func (row SessionStopRow) Validate() error {
	if err := row.RowHeader.Validate(); err != nil {
		return err
	}
	if row.Kind != "stop" {
		return fmt.Errorf("%w: stop row kind %q", ErrAgentLogRow, row.Kind)
	}
	if row.Reason == "" {
		return fmt.Errorf("%w: stop row has no reason", ErrAgentLogRow)
	}
	if row.WallMs < 0 || row.LogFailures < 0 {
		return fmt.Errorf("%w: stop row has a negative count", ErrAgentLogRow)
	}
	if row.TreeKilled != nil && *row.TreeKilled < 0 {
		return fmt.Errorf("%w: stop row has a negative tree count", ErrAgentLogRow)
	}
	return nil
}

// Validate refuses a summary row whose totals cannot describe one instance.
func (row SummaryRow) Validate() error {
	if err := row.RowHeader.Validate(); err != nil {
		return err
	}
	if row.Turns < 0 || row.ModelCalls < 0 || row.Turns > row.ModelCalls {
		return fmt.Errorf("%w: summary row has an impossible turn count", ErrAgentLogRow)
	}
	if row.LongestTurnMs < 0 || row.LongestGapMs < 0 {
		return fmt.Errorf("%w: summary row has a negative duration", ErrAgentLogRow)
	}
	if row.ToolCalls != nil && *row.ToolCalls < 0 {
		return fmt.Errorf("%w: summary row has a negative tool count", ErrAgentLogRow)
	}
	if row.TokenUsage != nil {
		for _, count := range []*int64{row.TokenUsage.Prompt, row.TokenUsage.Cached, row.TokenUsage.Completion, row.TokenUsage.Reasoning} {
			if count != nil && *count < 0 {
				return fmt.Errorf("%w: summary row has a negative token count", ErrAgentLogRow)
			}
		}
	}
	if row.CostUSD != nil && !summaryCostPattern.MatchString(*row.CostUSD) {
		return fmt.Errorf("%w: summary row has a non-canonical cost", ErrAgentLogRow)
	}
	for _, item := range row.Unpriced {
		if item.Prompt < 0 || item.Cached < 0 || item.Completion < 0 {
			return fmt.Errorf("%w: summary row has a negative unpriced count", ErrAgentLogRow)
		}
	}
	return nil
}

func containsString(haystack []string, needle string) bool {
	for _, candidate := range haystack {
		if candidate == needle {
			return true
		}
	}
	return false
}
