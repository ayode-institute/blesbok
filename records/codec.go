// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package records

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

var (
	// ErrInvalid rejects a record whose content is not a valid member of the schema.
	ErrInvalid = errors.New("invalid blesbok record")
	// ErrUnsupported rejects a version this build does not write or read.
	ErrUnsupported = errors.New("unsupported blesbok record version")
	// ErrConflict rejects an update that would rewrite immutable history.
	ErrConflict = errors.New("conflicting blesbok record")
	// ErrUnavailable rejects a read from state that is no longer usable.
	ErrUnavailable = errors.New("blesbok record state unavailable")
	// ErrLimit rejects work past a declared capacity bound.
	ErrLimit = errors.New("blesbok record capacity exceeded")

	integerPattern = regexp.MustCompile(`^(0|[1-9][0-9]*)$`)
)

// FieldError identifies a rejected field without copying its value, which may
// contain a secret.
type FieldError struct {
	Field string
	Class error
}

func (e *FieldError) Error() string { return fmt.Sprintf("%s: %v", e.Field, e.Class) }
func (e *FieldError) Unwrap() error { return e.Class }
func invalid(field string) error    { return &FieldError{Field: field, Class: ErrInvalid} }
func conflict(field string) error   { return fmt.Errorf("%s: %w", field, ErrConflict) }

// ErrorClass names the category of a record error for a diagnostic. It never
// includes the message, which may carry a credential or a pathname.
func ErrorClass(err error) string {
	if err == nil {
		return "none"
	}
	for _, pair := range []struct {
		e error
		s string
	}{{ErrInvalid, "invalid"}, {ErrUnsupported, "unsupported"}, {ErrConflict, "conflict"}, {ErrUnavailable, "unavailable"}, {ErrLimit, "limit"}} {
		if errors.Is(err, pair.e) {
			return pair.s
		}
	}
	return "unknown"
}

// digestDomain separates this schema's digests from any other use of SHA-256
// over similar bytes. It is part of the projection format, and the format is
// versioned by the marker file, so changing it is a format change.
const (
	recordDigestDomain = "blesbok-record/v1\n"
	indexDigestDomain  = "blesbok-record-index/v1\n"
	// hostDigestDomain is NOT part of the projection format: every raw journal
	// line already carries the host id this domain produced, and the journal is
	// a contract consumers store. Changing this string would give the same
	// machine two identities with nothing in the evidence to say they match, so
	// it keeps the value every journal line was written with.
	hostDigestDomain = "sassaby-host/v1\n"
)

// strictTree preserves integers and rejects every ambiguity a permissive JSON
// decoder would resolve for us: duplicate keys, null, non-integer numbers,
// reserved keys, unpaired surrogates and trailing data.
func strictTree(data []byte, limit int) (any, error) {
	if len(data) == 0 || len(data) > limit || !utf8.Valid(data) {
		return nil, invalid("json")
	}
	if err := surrogates(data); err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	value, err := readTree(decoder, 0)
	if err != nil {
		return nil, err
	}
	if _, err = decoder.Token(); err != io.EOF {
		return nil, invalid("trailing")
	}
	if _, ok := value.(map[string]any); !ok {
		return nil, invalid("object")
	}
	return value, nil
}

func readTree(decoder *json.Decoder, depth int) (any, error) {
	if depth > MaxDepth {
		return nil, invalid("depth")
	}
	token, err := decoder.Token()
	if err != nil {
		return nil, invalid("json")
	}
	switch x := token.(type) {
	case json.Delim:
		switch x {
		case '{':
			object := map[string]any{}
			for decoder.More() {
				key, e := decoder.Token()
				if e != nil {
					return nil, invalid("key")
				}
				name, ok := key.(string)
				if !ok {
					return nil, invalid("key")
				}
				// A leading underscore is the mount's metadata namespace, and the
				// others cannot appear in a collection path.
				if strings.HasPrefix(name, "_") || strings.ContainsAny(name, "/@=[]") {
					return nil, invalid("reserved-key")
				}
				if _, ok = object[name]; ok {
					return nil, invalid("duplicate-key")
				}
				value, e := readTree(decoder, depth+1)
				if e != nil {
					return nil, e
				}
				object[name] = value
			}
			end, e := decoder.Token()
			if e != nil || end != json.Delim('}') {
				return nil, invalid("object")
			}
			return object, nil
		case '[':
			array := []any{}
			for decoder.More() {
				value, e := readTree(decoder, depth+1)
				if e != nil {
					return nil, e
				}
				array = append(array, value)
			}
			end, e := decoder.Token()
			if e != nil || end != json.Delim(']') {
				return nil, invalid("array")
			}
			return array, nil
		default:
			return nil, invalid("delimiter")
		}
	case json.Number:
		if !integerPattern.MatchString(string(x)) {
			return nil, invalid("integer")
		}
		if _, e := strconv.ParseInt(string(x), 10, 64); e != nil {
			return nil, invalid("integer")
		}
		return x, nil
	case nil:
		return nil, invalid("null")
	default:
		return token, nil
	}
}

// surrogates refuses an unpaired UTF-16 escape before encoding/json can replace
// it with U+FFFD, which would silently change a stored string.
func surrogates(b []byte) error {
	inside := false
	for i := 0; i < len(b); i++ {
		if b[i] == '"' {
			inside = !inside
			continue
		}
		if !inside || b[i] != '\\' {
			continue
		}
		i++
		if i >= len(b) {
			return invalid("string")
		}
		if b[i] != 'u' {
			continue
		}
		if i+4 >= len(b) {
			return invalid("unicode")
		}
		n, e := strconv.ParseUint(string(b[i+1:i+5]), 16, 16)
		if e != nil {
			return invalid("unicode")
		}
		i += 4
		if n >= 0xdc00 && n <= 0xdfff {
			return invalid("unicode")
		}
		if n >= 0xd800 && n <= 0xdbff {
			if i+6 >= len(b) || b[i+1] != '\\' || b[i+2] != 'u' {
				return invalid("unicode")
			}
			low, e := strconv.ParseUint(string(b[i+3:i+7]), 16, 16)
			if e != nil || low < 0xdc00 || low > 0xdfff {
				return invalid("unicode")
			}
			i += 6
		}
	}
	return nil
}

// checkShape enforces the struct's exact field set: required fields present,
// optional fields non-empty when present, and no unknown keys anywhere.
func checkShape(value any, t reflect.Type, field string) error {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch t.Kind() {
	case reflect.Struct:
		object, ok := value.(map[string]any)
		if !ok {
			return invalid(field)
		}
		fields := map[string]reflect.Type{}
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			tag := strings.Split(f.Tag.Get("json"), ",")[0]
			if tag != "" && tag != "-" {
				fields[tag] = f.Type
			}
		}
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			tag := f.Tag.Get("json")
			key := strings.Split(tag, ",")[0]
			if key == "" || key == "-" {
				continue
			}
			value, present := object[key]
			optional := strings.Contains(tag, ",omitempty")
			if !optional && !present {
				return invalid(field + "." + key)
			}
			if optional && present && value == "" {
				return invalid(field + "." + key)
			}
		}
		for key, child := range object {
			ft, ok := fields[key]
			if !ok {
				return invalid(field + ".unknown-key")
			}
			if e := checkShape(child, ft, field+"."+key); e != nil {
				return e
			}
		}
	case reflect.Slice:
		array, ok := value.([]any)
		if !ok {
			return invalid(field)
		}
		for _, x := range array {
			if e := checkShape(x, t.Elem(), field); e != nil {
				return e
			}
		}
	case reflect.String:
		if _, ok := value.(string); !ok {
			return invalid(field)
		}
	case reflect.Int, reflect.Int64:
		if _, ok := value.(json.Number); !ok {
			return invalid(field)
		}
	case reflect.Bool:
		if _, ok := value.(bool); !ok {
			return invalid(field)
		}
	default:
		return invalid(field)
	}
	return nil
}

func decodeStrict[T any](data []byte) (T, error) {
	var out T
	tree, err := strictTree(data, MaxRecordBytes)
	if err != nil {
		return out, err
	}
	if err = checkShape(tree, reflect.TypeOf(out), "record"); err != nil {
		return out, err
	}
	if err = json.Unmarshal(data, &out); err != nil {
		return out, invalid("json")
	}
	return out, nil
}

// canonical renders a value the one way this schema stores it: object keys
// sorted, integers preserved verbatim, no HTML escaping.
func canonical(v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, invalid("encode")
	}
	decoder := json.NewDecoder(bytes.NewReader(b))
	decoder.UseNumber()
	var tree any
	if err = decoder.Decode(&tree); err != nil {
		return nil, err
	}
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	if err = encoder.Encode(tree); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(out.Bytes(), []byte("\n")), nil
}

// DigestOf returns the canonical digest of an arbitrary value, used for the
// immutable-identity comparison and for repair verification.
func DigestOf(v any) (string, error) {
	b, err := canonical(v)
	if err != nil {
		return "", err
	}
	return digestBytes(b), nil
}

func digestBytes(b []byte) string { s := sha256.Sum256(b); return hex.EncodeToString(s[:]) }

// digestRecord is the envelope digest: SHA-256 over the canonical record with
// the digest field cleared.
func digestRecord(r Record) (string, error) {
	r.Digest = ""
	b, err := canonical(r)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(append([]byte(recordDigestDomain), b...))
	return hex.EncodeToString(sum[:]), nil
}

// Encode renders a record canonically and stamps its digest.
func Encode(r Record) ([]byte, error) {
	r.Digest = ""
	if err := r.validateContent(); err != nil {
		return nil, err
	}
	digest, err := digestRecord(r)
	if err != nil {
		return nil, err
	}
	r.Digest = digest
	b, err := canonical(r)
	if err != nil {
		return nil, err
	}
	if len(b) > MaxRecordBytes {
		return nil, ErrLimit
	}
	return b, nil
}

// Decode parses and fully validates one canonical record.
func Decode(b []byte) (Record, error) {
	r, err := decodeStrict[Record](b)
	if err != nil {
		return r, err
	}
	if err = r.Validate(); err != nil {
		return r, err
	}
	if !bytes.Equal(b, mustCanonical(r)) {
		return r, invalid("noncanonical")
	}
	return r, nil
}

func mustCanonical(r Record) []byte {
	b, err := canonical(r)
	if err != nil {
		return nil
	}
	return b
}

// Validate checks a record's content and that its digest matches it, so a record
// assembled in memory cannot be admitted with a forged identity.
func (r Record) Validate() error {
	if err := r.validateContent(); err != nil {
		return err
	}
	if !shaPattern.MatchString(r.Digest) {
		return invalid("digest")
	}
	digest, err := digestRecord(r)
	if err != nil {
		return err
	}
	if digest != r.Digest {
		return invalid("digest")
	}
	return nil
}

// DecodeCorrelation parses the correlation wire value.
func DecodeCorrelation(b []byte) (Correlation, error) {
	v, err := decodeStrict[Correlation](b)
	if err == nil {
		err = v.Validate()
	}
	return v, err
}

// HostID derives this machine's opaque host identity. It is a domain-separated
// digest of the machine id, never a hostname: a hostname is both guessable and
// mutable, and this value is written into evidence.
func HostID(machineID string) (string, error) {
	s := strings.TrimSpace(machineID)
	if len(s) != 32 {
		return "", ErrUnavailable
	}
	for _, c := range s {
		if !strings.ContainsRune("0123456789abcdef", c) {
			return "", ErrUnavailable
		}
	}
	sum := sha256.Sum256([]byte(hostDigestDomain + s))
	return hex.EncodeToString(sum[:]), nil
}
