package common

import (
	"encoding/json"
	"slices"
	"strings"
	"unicode"
)

// Record checks are separate from the envelope. Context, removes and puts
// share a verified byte stream but have very different public fields.
const (
	monitorFieldLimit  = 16 << 20
	monitorRecordLimit = 64 << 20
)

func monitorText(v any) bool         { _, ok := v.(string); return ok }
func monitorNullableText(v any) bool { return v == nil || monitorText(v) }
func monitorBool(v any) bool         { _, ok := v.(bool); return ok }
func monitorInt(v any) bool {
	n, ok := v.(json.Number)
	return ok && !strings.ContainsAny(string(n), ".Ee")
}
func monitorNumber(v any) bool {
	n, ok := v.(json.Number)
	if !ok {
		return false
	}
	_, err := n.Float64()
	return err == nil
}
func monitorScalar(v any) bool {
	return v == nil || monitorText(v) || monitorBool(v) || monitorInt(v) || monitorNumber(v)
}

// json.Number preserves integral parameters outside the float64 safe range.
// Reject overflowing floats even inside the arbitrary restore summary.
func validMonitorValues(v any) bool {
	switch x := v.(type) {
	case []any:
		for _, child := range x {
			if !validMonitorValues(child) {
				return false
			}
		}
	case map[string]any:
		for key, child := range x {
			if len(key) > monitorFieldLimit || !validMonitorValues(child) {
				return false
			}
		}
	case string:
		return len(x) <= monitorFieldLimit
	case json.Number:
		return monitorInt(x) || monitorNumber(x)
	}
	return true
}

func monitorParent(path string) string {
	if path == "/" {
		return ""
	}
	i := strings.LastIndexByte(path, '/')
	if i <= 0 {
		return "/"
	}
	return path[:i]
}

func (s MonitorSelection) contains(path string) bool {
	if len(path) > 4096 || !validQueryPath(path) {
		return false
	}
	if s.ScopePath != "/" && path != s.ScopePath && !strings.HasPrefix(path, s.ScopePath+"/") {
		return false
	}
	return s.Depth == nil || strings.Count(strings.TrimSuffix(path, "/"), "/")-strings.Count(strings.TrimSuffix(s.ScopePath, "/"), "/") <= *s.Depth
}

func monitorParameters(values any, source string) bool {
	list, ok := values.([]any)
	if !ok {
		return false
	}
	names := make(map[string]bool, len(list))
	for _, entry := range list {
		var name, value, redacted any
		if source == "" {
			row, ok := entry.([]any)
			if !ok || len(row) != 3 {
				return false
			}
			name, value, redacted = row[0], row[1], row[2]
		} else {
			row, ok := entry.(map[string]any)
			if !ok || row["source_path"] != source {
				return false
			}
			name, value, redacted = row["name"], row["value"], row["redacted"]
			_, present := row["value"]
			if present == (redacted == true) || len(row) != 3 && !present || len(row) != 4 && present {
				return false
			}
		}
		key, ok := name.(string)
		if !ok || key == "" || names[key] || !monitorBool(redacted) || !monitorScalar(value) || redacted == true && value != nil {
			return false
		}
		names[key] = true
	}
	return true
}

func monitorStrings(value any) bool {
	items, ok := value.([]any)
	if !ok {
		return false
	}
	for _, v := range items {
		if !monitorText(v) {
			return false
		}
	}
	return true
}

func monitorContext(item []any, s MonitorSelection) bool {
	ancestors, ok := item[1].([]any)
	if !ok {
		return false
	}
	switch item[3] {
	case nil, "not_begun", "ancestor_suspended", "service_halt", "recovery_halt":
	default:
		return false
	}
	expected := ""
	if slices.Contains(s.FieldGroups, "parameters") {
		expected = monitorParent(s.ScopePath)
	}
	for _, x := range ancestors {
		row, ok := x.(map[string]any)
		if !ok || expected == "" || len(row) != 3 || row["source_path"] != expected || !monitorParameters(row["user"], expected) || !monitorParameters(row["generated"], expected) {
			return false
		}
		expected = monitorParent(expected)
	}
	if expected != "" {
		return false
	}
	if !slices.Contains(s.FieldGroups, "service") {
		return item[2] == nil
	}
	service, ok := item[2].(map[string]any)
	if !ok || len(service) != 8 || !monitorInt(service["flag"]) || !monitorStrings(service["halt_causes"]) || !monitorParameters(service["generated_defaults"], "/") {
		return false
	}
	for _, key := range []string{"message", "status_reason", "last_checkpoint_at"} {
		if v, ok := service[key]; !ok || !monitorNullableText(v) {
			return false
		}
	}
	restore, found := service["restore_summary"]
	_, object := restore.(map[string]any)
	if !found || restore != nil && !object {
		return false
	}
	halted := service["status"] == "halted"
	return (halted || service["status"] == "running") && halted == (item[3] == "service_halt" || item[3] == "recovery_halt")
}

type monitorShape map[string]func(any) bool

func (s monitorShape) matches(value any) bool {
	obj, ok := value.(map[string]any)
	if !ok || len(obj) != len(s) {
		return false
	}
	for key, valid := range s {
		if field, found := obj[key]; !found || !valid(field) {
			return false
		}
	}
	return true
}
func (s monitorShape) list(value any) bool {
	list, ok := value.([]any)
	if !ok {
		return false
	}
	for _, obj := range list {
		if !s.matches(obj) {
			return false
		}
	}
	return true
}

var (
	monitorTime       = monitorShape{"time": monitorText}
	monitorEvent      = monitorShape{"name": monitorText, "initial_value": monitorBool}
	monitorMeter      = monitorShape{"name": monitorText, "min_value": monitorInt, "max_value": monitorInt}
	monitorLimit      = monitorShape{"name": monitorText, "limit": monitorInt}
	monitorClaim      = monitorShape{"limit_name": monitorText, "node_path": monitorNullableText, "tokens": monitorInt}
	monitorRepeat     = monitorShape{"type_id": monitorText, "name": monitorText, "start_date": monitorText, "end_date": monitorText, "step": monitorInt}
	monitorLiveRepeat = monitorShape{"name": monitorText, "start_date": monitorText, "end_date": monitorText, "step": monitorInt, "value": monitorInt}
	monitorLiveEvent  = monitorShape{"name": monitorText, "value": monitorBool}
	monitorLiveMeter  = monitorShape{"name": monitorText, "min_value": monitorInt, "max_value": monitorInt, "value": monitorInt}
	monitorLiveLimit  = monitorShape{"name": monitorText, "limit": monitorInt, "value": monitorInt}
	monitorUsage      = monitorShape{"value": monitorInt, "node_paths": monitorStrings}
	monitorRef        = monitorShape{"path": monitorText, "origin": func(v any) bool { return v == "anticipated" || v == "current" }}
)

func monitorDefinition(f []any, root bool) bool {
	if len(f) != len(fullDefinitionKeys) || !monitorNullableText(f[0]) || !monitorNullableText(f[1]) || !monitorNullableText(f[2]) {
		return false
	}
	if root && !slices.ContainsFunc(f[3:], func(v any) bool { return v != nil }) {
		return true
	}
	return monitorTime.list(f[3]) && (f[4] == nil || monitorRepeat.matches(f[4])) && monitorEvent.list(f[5]) && monitorMeter.list(f[6]) && monitorLimit.list(f[7]) && monitorClaim.list(f[8])
}

func monitorCalendar(v any) bool {
	if v == nil {
		return true
	}
	m, ok := v.(map[string]any)
	if !ok || len(m) != 6 {
		return false
	}
	for _, key := range []string{"initial_time", "flow_time", "initial_real_time", "last_real_time"} {
		if text, found := m[key]; !found || !monitorNullableText(text) {
			return false
		}
	}
	for _, key := range []string{"duration", "increment"} {
		if n, found := m[key]; !found || n != nil && !monitorNumber(n) {
			return false
		}
	}
	return true
}

func monitorRuntime(f, summary []any) bool {
	if len(f) != len(fullRuntimeKeys) || f[14] != summary[3] || f[4] != summary[6] || f[0] != nil && !monitorBool(f[0]) || !monitorCalendar(f[1]) || !monitorNullableText(f[2]) {
		return false
	}
	if f[3] != nil && (!monitorInt(f[3]) || strings.HasPrefix(string(f[3].(json.Number)), "-") && f[3] != json.Number("-0")) {
		return false
	}
	for _, v := range f[5:10] {
		if !monitorNullableText(v) {
			return false
		}
	}
	if f[19] != nil && !monitorInt(f[19]) || !monitorBool(f[20]) || !monitorBool(f[21]) {
		return false
	}
	if f[13] != nil {
		r, ok := f[13].(map[string]any)
		if !ok || len(r) != 1 || !monitorLiveRepeat.matches(r["r"]) || r["r"].(map[string]any)["value"] != f[19] {
			return false
		}
	}
	for i, shape := range []monitorShape{monitorLiveEvent, monitorLiveMeter, monitorLiveLimit} {
		if !shape.list(f[10+i]) {
			return false
		}
		items := f[10+i].([]any)
		values, ok := f[15+i].(map[string]any)
		if !ok || len(items) != len(values) {
			return false
		}
		seen := make(map[string]bool, len(items))
		for _, item := range items {
			obj := item.(map[string]any)
			name := obj["name"].(string)
			actual, ok := values[name]
			if !ok || seen[name] {
				return false
			}
			seen[name] = true
			if i == 2 {
				if !monitorUsage.matches(actual) {
					return false
				}
				actual = actual.(map[string]any)["value"]
			}
			if obj["value"] != actual {
				return false
			}
		}
	}
	times, ok := f[18].(map[string]any)
	if !ok {
		return false
	}
	for _, value := range times {
		if !monitorBool(value) {
			return false
		}
	}
	return true
}

func monitorArtifacts(f []any, kind string) bool {
	if len(f) != len(fullArtifactKeys) || !monitorNullableText(f[2]) || f[3] != (kind != "task") {
		return false
	}
	return (f[0] == nil || monitorRef.matches(f[0])) && (f[1] == nil || monitorRef.matches(f[1]))
}

func monitorIdentifier(s string) bool {
	if s == "" {
		return false
	}
	for i, r := range s {
		if r == '_' || unicode.IsLetter(r) || unicode.In(r, unicode.Nl, unicode.Other_ID_Start) {
			continue
		}
		if i == 0 || !unicode.In(r, unicode.Mn, unicode.Mc, unicode.Nd, unicode.Pc, unicode.Other_ID_Continue) {
			return false
		}
	}
	return true
}

var monitorBuiltins = map[string]string{"takler.bunch": "bunch", "takler.flow": "flow", "takler.container": "container", "takler.task": "task", "takler.shell": "task"}

func monitorExtension(v any, kind, typeID string, runtime bool) bool {
	if builtin, found := monitorBuiltins[typeID]; found {
		return v == nil && kind == builtin
	}
	if !runtime {
		return v == nil
	}
	obj, ok := v.(map[string]any)
	if !ok || len(obj) == 0 {
		return false
	}
	for key, x := range obj {
		if !monitorIdentifier(key) || !monitorScalar(x) {
			return false
		}
		switch strings.ToLower(key) {
		case "job_password", "password", "secret", "auth", "runtime_data", "type_data":
			return false
		}
	}
	return true
}

func monitorFact(v any, tree int64) (*MonitorCheck, bool) {
	if v == nil {
		return nil, true
	}
	row, ok := v.([]any)
	if !ok || len(row) != 4 || !monitorInt(row[1]) || !monitorText(row[2]) || !validQueryUTC(row[2].(string)) || row[3] != nil && !monitorBool(row[3]) {
		return nil, false
	}
	switch row[0] {
	case "time", "dependency", "limit", "completion", "checked", "local_capacity", "registered", "spawned", "command_succeeded", "not_started", "submission_unknown", "init", "failed":
	default:
		return nil, false
	}
	at, err := row[1].(json.Number).Int64()
	if err != nil || at <= 0 || at > tree {
		return nil, false
	}
	fact := &MonitorCheck{Reason: row[0].(string), Tree: at, CheckedAt: row[2].(string)}
	if b, ok := row[3].(bool); ok {
		fact.Completion = &b
	}
	return fact, true
}

func decodeMonitorNode(item []any, s MonitorSelection, tree int64) (*MonitorNode, bool) {
	packed, ok := item[1].([]any)
	if !ok || len(packed) != 5 {
		return nil, false
	}
	path, _ := packed[0].(string)
	children, ok := packed[2].([]any)
	if !s.contains(path) || !ok || packed[1] != monitorOptional(monitorParent(path)) {
		return nil, false
	}
	summary, ok := packed[3].([]any)
	if !ok || len(summary) != len(fullSummaryKeys) {
		return nil, false
	}
	name, ok := summary[0].(string)
	kind, _ := summary[1].(string)
	typeID, _ := summary[2].(string)
	status, _ := summary[3].(string)
	if !ok || path != "/" && path[strings.LastIndexByte(path, '/')+1:] != name || !queryKinds[kind] || typeID == "" || !queryStatuses[status] || !monitorBool(summary[4]) {
		return nil, false
	}
	if (path == "/") != (kind == "bunch") || (monitorParent(path) == "/") != (kind == "flow") || kind == "task" && len(children) != 0 {
		return nil, false
	}
	gen, _ := summary[5].(string)
	attempt, _ := summary[6].(string)
	if (gen != "") != (kind == "task" || kind == "flow") || summary[5] != monitorOptional(gen) || summary[6] != monitorOptional(attempt) || attempt != "" && kind != "task" {
		return nil, false
	}
	node := &MonitorNode{Path: path, ParentPath: monitorParent(path), Name: name, NodeKind: kind, TypeID: typeID, Status: status, Suspended: summary[4].(bool), DefinitionGeneration: gen, AttemptID: attempt, fields: s.FieldGroups}
	seen := make(map[string]bool, len(children))
	node.ChildPaths = make([]string, len(children))
	for i, child := range children {
		key, _ := child.(string)
		if seen[key] || !s.contains(key) || monitorParent(key) != path {
			return nil, false
		}
		seen[key] = true
		node.ChildPaths[i] = key
	}
	values, ok := packed[4].([]any)
	if !ok {
		return nil, false
	}
	for _, key := range s.FieldGroups {
		if key == "summary" || key == "service" {
			continue
		}
		if len(values) == 0 {
			return nil, false
		}
		fields, ok := values[0].([]any)
		if !ok {
			return nil, false
		}
		values = values[1:]
		switch key {
		case "definition":
			ok = monitorDefinition(fields, path == "/")
		case "runtime":
			ok = monitorRuntime(fields, summary)
			node.SubmissionUnknown = ok && fields[9] != nil
		case "parameters":
			ok = len(fields) == 2 && monitorParameters(fields[0], "") && monitorParameters(fields[1], "")
		case "artifacts":
			ok = monitorArtifacts(fields, kind)
		default:
			return nil, false
		}
		if !ok {
			return nil, false
		}
	}
	node.LastCheck, ok = monitorFact(item[2], tree)
	if len(values) != 0 || !ok || !monitorExtension(item[3], kind, typeID, slices.Contains(s.FieldGroups, "runtime")) {
		return nil, false
	}
	return node, true
}

func monitorOptional(value string) any {
	if value == "" {
		return nil
	}
	return value
}
