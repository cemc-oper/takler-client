package common

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"sync"
)

// MonitorError reports a protocol category without echoing payloads or credentials.
type MonitorError struct{ Code string }

func (e *MonitorError) Error() string { return "monitor: " + e.Code }

type MonitorPosition struct {
	Tree        int64 `json:"tree"`
	Observation int64 `json:"observation"`
}

func (p MonitorPosition) Covers(other MonitorPosition) bool {
	return p.Tree >= other.Tree && p.Observation >= other.Observation
}

type MonitorSelection struct {
	ScopePath   string   `json:"scope_path"`
	Depth       *int     `json:"depth"`
	FieldGroups []string `json:"field_groups"`
}

func (s MonitorSelection) digest() string {
	raw, _ := json.Marshal([]any{1, s.ScopePath, s.Depth, s.FieldGroups})
	canonical, _, _ := fullCanonical(raw)
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:])
}

type monitorProof struct {
	Count  int    `json:"count"`
	Size   int    `json:"size"`
	SHA256 string `json:"sha256"`
}
type monitorBlob struct {
	BlobID string `json:"blob_id"`
	Size   int    `json:"size"`
	SHA256 string `json:"sha256"`
}

type monitorDocument struct {
	Op            string           `json:"op"`
	Version       int              `json:"version"`
	RequestID     string           `json:"request_id"`
	Selection     MonitorSelection `json:"selection"`
	FieldGroups   []string         `json:"field_groups"`
	Explanations  []string         `json:"explanations"`
	PageBytes     int              `json:"page_bytes"`
	PageNodes     int              `json:"page_nodes"`
	ChunkBytes    int              `json:"chunk_bytes"`
	FieldBytes    int              `json:"field_bytes"`
	BatchBytes    int              `json:"batch_bytes"`
	IdleSeconds   int              `json:"idle_seconds"`
	BatchSeconds  int              `json:"batch_seconds"`
	SessionID     string           `json:"session_id"`
	MonitorID     string           `json:"monitor_id"`
	SelectionHash string           `json:"selection_hash"`
	BatchID       string           `json:"batch_id"`
	Position      MonitorPosition  `json:"position"`
	Source        *MonitorPosition `json:"source"`
	Target        MonitorPosition  `json:"target"`
	AsOf          string           `json:"as_of"`
	Cursor        string           `json:"cursor"`
	NextCursor    *string          `json:"next_cursor"`
	Index         int64            `json:"index"`
	Count         int              `json:"count"`
	Payload       []byte           `json:"payload"`
	Blob          *monitorBlob     `json:"blob"`
	BlobID        string           `json:"blob_id"`
	Offset        int              `json:"offset"`
	Proof         *monitorProof    `json:"proof"`
	Code          string           `json:"code"`
}

// Use the checked-in contract for exact keys (including required nulls),
// integer ranges and allowed error names. Only the monitor subset of JSON
// Schema is supported here. Unknown shapes are refused.
type monitorField struct {
	Type       string                   `json:"type"`
	Properties map[string]*monitorField `json:"properties"`
	Defs       map[string]*monitorField `json:"$defs"`
	Ref        string                   `json:"$ref"`
	Choices    []*monitorField          `json:"anyOf"`
	Enum       []string                 `json:"enum"`
	Min        int64                    `json:"minimum"`
	Max        *int64                   `json:"maximum"`
	Below      *int64                   `json:"exclusiveMaximum"`
	Above      *int64                   `json:"exclusiveMinimum"`
	Pattern    string                   `json:"pattern"`
}

//go:embed monitor_v1_schema.json
var monitorSchemaJSON []byte
var monitorSchemas = sync.OnceValue(func() map[string]map[string]*monitorField {
	var schemas map[string]map[string]*monitorField
	if err := json.Unmarshal(monitorSchemaJSON, &schemas); err != nil {
		panic(err)
	}
	return schemas
})
var monitorToken = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,128}$`)
var monitorDigest = regexp.MustCompile(`^[0-9a-f]{64}$`)
var monitorGroups = []string{"summary", "definition", "parameters", "runtime", "artifacts", "service"}

func (s *monitorField) accepts(value any, defs map[string]*monitorField) bool {
	if s == nil {
		return false
	}
	if s.Ref != "" {
		return defs[strings.TrimPrefix(s.Ref, "#/$defs/")].accepts(value, defs)
	}
	if s.Choices != nil {
		for _, choice := range s.Choices {
			if choice.accepts(value, defs) {
				return true
			}
		}
		return false
	}
	switch s.Type {
	case "object":
		obj, ok := value.(map[string]any)
		if !ok || len(obj) != len(s.Properties) {
			return false
		}
		for name, property := range s.Properties {
			v, found := obj[name]
			if !found || !property.accepts(v, defs) {
				return false
			}
		}
		return true
	case "integer":
		n, ok := value.(json.Number)
		if !ok {
			return false
		}
		i, err := n.Int64()
		return err == nil && i >= s.Min && (s.Max == nil || i <= *s.Max) && (s.Below == nil || i < *s.Below) && (s.Above == nil || i > *s.Above)
	case "string":
		text, ok := value.(string)
		if !ok || s.Enum != nil && !slices.Contains(s.Enum, text) {
			return false
		}
		switch s.Pattern {
		case "":
			return true
		case monitorToken.String():
			return monitorToken.MatchString(text)
		case monitorDigest.String():
			return monitorDigest.MatchString(text)
		}
	case "array":
		list, ok := value.([]any)
		if !ok {
			return false
		}
		for _, item := range list {
			if _, ok := item.(string); !ok {
				return false
			}
		}
		return true
	case "null":
		return value == nil
	}
	return false
}

func decodeMonitor(raw []byte, request bool) (*monitorDocument, error) {
	invalid := &MonitorError{"invalid_document"}
	if len(raw) > QueryMaxPageBytes {
		return nil, &MonitorError{"resource_exhausted"}
	}
	value, err := strictWireJSON(raw)
	obj, ok := value.(map[string]any)
	if err != nil || !ok {
		return nil, invalid
	}
	side := "replies"
	if request {
		side = "requests"
	}
	op, _ := obj["op"].(string)
	schema := monitorSchemas()[side][op]
	if schema == nil || !schema.accepts(obj, schema.Defs) {
		return nil, invalid
	}
	var d monitorDocument
	if queryDecode(raw, &d) != nil {
		return nil, invalid
	}
	if d.Version != 1 {
		return nil, &MonitorError{"unsupported_version"}
	}
	if body, ok := obj["payload"].(string); ok && (len(d.Payload) == 0 || base64.StdEncoding.EncodeToString(d.Payload) != body) {
		return nil, invalid
	}
	switch d.Op {
	case "supported":
		if !slices.Equal(d.FieldGroups, monitorGroups) || len(d.Explanations) == 0 {
			return nil, invalid
		}
		seen := make(map[string]bool)
		for _, item := range d.Explanations {
			if seen[item] {
				return nil, invalid
			}
			seen[item] = true
		}
	case "open":
		if len(d.Selection.ScopePath) > 4096 || !validQueryPath(d.Selection.ScopePath) || !validQueryGroups(d.Selection.FieldGroups, false) {
			return nil, invalid
		}
	case "batch":
		if !validQueryUTC(d.AsOf) || d.Source != nil && (!d.Target.Covers(*d.Source) || d.Target == *d.Source) {
			return nil, invalid
		}
	case "data":
		if (d.NextCursor == nil) != (d.Proof != nil) || (d.Blob == nil) == (d.Payload == nil) {
			return nil, invalid
		}
		if d.Blob != nil && d.Count != 1 || d.Payload != nil && (!bytes.HasSuffix(d.Payload, []byte{'\n'}) || bytes.Count(d.Payload, []byte{'\n'}) != d.Count) {
			return nil, invalid
		}
	case "part":
		if len(d.Payload) > QueryMaxChunkBytes || d.Offset+len(d.Payload) > d.Blob.Size {
			return nil, invalid
		}
	}
	return &d, nil
}
