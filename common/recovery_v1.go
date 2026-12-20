// Recovery v1 is independent of command and query envelopes. Both transports
// carry exactly the same bounded UTF-8 document.
package common

import (
	_ "embed"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"
)

const (
	RecoveryMaxRequest = 16 << 10
	RecoveryMaxPage    = 256 << 10
	RecoveryPrefix     = "/v1/recovery/"
)

var recoveryMethods = map[string]string{
	"capabilities": "GetCapabilities", "inspect": "Inspect", "resolve": "Resolve",
	"confirm": "Confirm", "cancel": "Cancel", "operation": "GetOperation",
}

// Only this closed subset of the checked-in schema is used. No references
// from peer documents are ever resolved.
type recoveryField struct {
	Type             string
	Properties       map[string]*recoveryField
	Required         []string
	Definitions      map[string]*recoveryField `json:"$defs"`
	Ref              string                    `json:"$ref"`
	Pattern          *regexp.Regexp
	Const            *string
	Enum             []string
	Minimum, Maximum *int64
	MinItems         int
	MaxItems         *int
	Items            *recoveryField
}

//go:embed recovery_v1_schema.json
var recoverySchemaJSON []byte
var recoverySchemas = sync.OnceValue(func() map[string]map[string]*recoveryField {
	var schemas map[string]map[string]*recoveryField
	if err := json.Unmarshal(recoverySchemaJSON, &schemas); err != nil {
		panic(err)
	}
	return schemas
})

func (s *recoveryField) accepts(v any, defs map[string]*recoveryField) bool {
	if s == nil {
		return false
	}
	if s.Ref != "" {
		return defs[strings.TrimPrefix(s.Ref, "#/$defs/")].accepts(v, defs)
	}
	switch s.Type {
	case "object":
		m, ok := v.(map[string]any)
		if !ok {
			return false
		}
		for _, k := range s.Required {
			if _, ok := m[k]; !ok {
				return false
			}
		}
		for k, f := range m {
			if !s.Properties[k].accepts(f, defs) {
				return false
			}
		}
		return true
	case "integer":
		n, ok := v.(json.Number)
		i, err := n.Int64()
		return ok && err == nil && (s.Minimum == nil || i >= *s.Minimum) && (s.Maximum == nil || i <= *s.Maximum)
	case "boolean":
		_, ok := v.(bool)
		return ok
	case "string":
		str, ok := v.(string)
		return ok && (s.Const == nil || str == *s.Const) && (s.Enum == nil || slices.Contains(s.Enum, str)) && (s.Pattern == nil || s.Pattern.MatchString(str))
	case "array":
		a, ok := v.([]any)
		if !ok || len(a) < s.MinItems || s.MaxItems != nil && len(a) > *s.MaxItems {
			return false
		}
		for _, f := range a {
			if !s.Items.accepts(f, defs) {
				return false
			}
		}
		return true
	}
	return false
}

// RecoveryDocument preserves JSON integers, exact field names and optional
// cursor omission. EncodeRecoveryV1 revalidates even a previously decoded map.
type RecoveryDocument map[string]any

func (m RecoveryDocument) number(k string) int64 {
	i, _ := m[k].(json.Number).Int64()
	return i
}

func distinctRecoveryValues(values []any) bool {
	seen := map[any]bool{}
	for _, v := range values {
		if seen[v] {
			return false
		}
		seen[v] = true
	}
	return true
}

func recoveryPrintable(value string) bool {
	return strings.IndexFunc(value, func(r rune) bool { return !unicode.IsPrint(r) }) < 0
}

func recoveryTarget(path string) bool {
	return len(path) <= 1024 && strings.Count(path, "/") >= 2 && recoveryPrintable(path) &&
		!strings.ContainsAny(path, `\*?[]:`) && validQueryPath(path)
}

func (m RecoveryDocument) validInventory() bool {
	selection := m["selected"].(map[string]any)
	utc := selection["saved_at"].(string)
	if strings.HasPrefix(utc, "0000-") || !validQueryUTC(utc) || (selection["source"] == "primary") != (selection["reason"] == "primary") {
		return false
	}
	entries, issues := m["entries"].([]any), m["issues"].([]any)
	total, unresolved := m.number("total"), m.number("unresolved")
	end := m.number("offset") + int64(len(entries))
	if end > total || (m["next_cursor"] != "") != (end < total) || total != 0 && len(entries) == 0 ||
		unresolved < int64(len(issues)) || unresolved > total+int64(len(issues)) ||
		m["approved"] == true && unresolved != 0 || !distinctRecoveryValues(issues) ||
		unresolved == 0 && (m["evidence"] == "" || m["scope"] == "") {
		return false
	}
	seen := map[string]bool{}
	for _, v := range entries {
		item := v.(map[string]any)
		id := item["item"].(string)
		if seen[id] || !recoveryTarget(item["path"].(string)) || item["action"] != "" && (item["evidence"] == "" || unresolved == 0) {
			return false
		}
		seen[id] = true
	}
	return true
}

func (m RecoveryDocument) validResult() bool {
	phase, backend, state, flag := m["phase"], m["backend"], m["state"], m.number("flag")
	expected := map[string]string{"confirm": "approved", "resolve": "resolved", "cancel": "settled"}[m["kind"].(string)]
	verified := m["verified"].(bool)
	if !slices.Contains([]int64{0, 14, 32, 33}, flag) || verified != (phase == expected) || verified && (flag != 0 || m["snapshot"] == "") {
		return false
	}
	if m["kind"] == "cancel" {
		if phase == "resolved" || phase == "approved" || phase == "accepted" && backend != "accepted" {
			return false
		}
		if phase == "settled" && backend != "exited" && backend != "terminated" && backend != "not_started" {
			return false
		}
	} else if backend != "none" || phase != "pending" && phase != expected || flag == 0 && !verified {
		return false
	}
	switch phase {
	case "approved":
		return state == "held"
	case "settled", "resolved":
		return state == "aborted" || state == "complete"
	}
	return true
}

func recoveryFlag(code string) int64 {
	switch code {
	case "not_found", "unknown_operation":
		return 10
	case "unsupported", "unsupported_backend", "unsupported_version":
		return 13
	case "operation_conflict", "operation_final", "target_changed", "item_changed", "not_recovering", "not_verifiable", "already_pending":
		return 14
	case "invalid_request", "invalid_operation", "oversize", "invalid_cursor":
		return 15
	case "attempt_mismatch", "generation_conflict":
		return 32
	case "forbidden", "unauthorized":
		return 43
	case "internal_error":
		return 99
	default:
		return 33
	}
}

func (m RecoveryDocument) consistent() bool {
	switch m["op"] {
	case "capabilities":
		versions := m["versions"].([]any)
		return distinctRecoveryValues(versions) && slices.Contains(versions, any(json.Number("1")))
	case "cancel":
		reason := m["reason"].(string)
		return recoveryTarget(m["path"].(string)) && len(reason) <= 256 && strings.TrimSpace(reason) != "" && recoveryPrintable(reason)
	case "supported":
		ops := m["operations"].([]any)
		return len(ops) > 0 && ops[0] == "capabilities" && distinctRecoveryValues(ops) &&
			(m["backend"] == "local") == slices.Contains(ops, any("cancel")) && (m["access"] != "disabled" || len(ops) == 1)
	case "inventory":
		return m.validInventory()
	case "result":
		return m.validResult()
	case "error":
		return m.number("flag") == recoveryFlag(m["code"].(string))
	default:
		return true
	}
}

// DecodeRecoveryV1 checks a single document, optionally bound to a method.
func DecodeRecoveryV1(raw []byte, request bool, expected string) (RecoveryDocument, error) {
	limit, side := RecoveryMaxPage, "replies"
	if request {
		limit, side = RecoveryMaxRequest, "requests"
	}
	if len(raw) > limit {
		return nil, errors.New("oversize")
	}
	obj, err := strictWireJSON(raw)
	m, ok := obj.(map[string]any)
	op, _ := m["op"].(string)
	schema := recoverySchemas()[side][op]
	if err != nil || !ok || schema == nil || expected != "" && op != expected || !schema.accepts(m, schema.Definitions) || !RecoveryDocument(m).consistent() {
		return nil, errors.New("invalid recovery document")
	}
	return m, nil
}

func EncodeRecoveryV1(m RecoveryDocument, request bool) ([]byte, error) {
	// encoding/json would silently replace a malformed path or reason.
	for _, v := range m {
		if s, ok := v.(string); ok && !utf8.ValidString(s) {
			return nil, errors.New("invalid recovery document")
		}
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return nil, errors.New("invalid recovery document")
	}
	if _, err = DecodeRecoveryV1(raw, request, ""); err != nil {
		return nil, err
	}
	return raw, nil
}

func recoveryResponseTo(request RecoveryDocument, raw []byte) (RecoveryDocument, error) {
	reply, err := DecodeRecoveryV1(raw, false, "")
	if err != nil {
		return nil, err
	}
	switch reply["op"] {
	case "error":
		if reply["operation"] == "" || reply["operation"] == request["operation"] {
			return reply, nil
		}
	case "supported":
		if request["op"] == "capabilities" {
			return reply, nil
		}
	case "inventory":
		if request["op"] == "inspect" {
			return reply, nil
		}
	case "result":
		session := request["session"]
		if request["op"] == "cancel" {
			session = request["instance"]
		}
		if request["operation"] == reply["operation"] && (request["op"] == "operation" || request["op"] == reply["kind"] && session == reply["session"]) {
			return reply, nil
		}
	}
	return nil, errors.New("unrelated recovery reply")
}
