package common

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"slices"
	"strings"
	"testing"
)

type monitorFixtures struct {
	Selection MonitorSelection
	Baseline  []string
	Lines     map[string]string
	Cases     []struct {
		ID      string
		Records []string
		Valid   bool
	}
}

func monitorCases(t *testing.T) monitorFixtures {
	t.Helper()
	var f monitorFixtures
	data, err := os.ReadFile("testdata/monitor_view_vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatal(err)
	}
	return f
}
func (f monitorFixtures) payload(keys []string) []byte {
	var b bytes.Buffer
	for _, key := range keys {
		b.WriteString(f.Lines[key])
		b.WriteByte('\n')
	}
	return b.Bytes()
}
func (f monitorFixtures) header(baseline bool) *monitorDocument {
	h := &monitorDocument{Op: "batch", Version: 1, SessionID: "service", MonitorID: "reader", BatchID: "batch", SelectionHash: f.Selection.digest(), Cursor: "first", Target: MonitorPosition{Tree: 7}, AsOf: "2026-12-18T08:00:00Z"}
	if !baseline {
		p := h.Target
		h.Source = &p
		h.Target.Tree++
	}
	return h
}
func monitorChecksum(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
func testMonitorPage(h *monitorDocument, data []byte) *monitorDocument {
	p := *h
	p.Op = "data"
	p.Payload = data
	p.Count = bytes.Count(data, []byte{'\n'})
	p.Proof = &monitorProof{Count: p.Count, Size: len(data), SHA256: monitorChecksum(data)}
	return &p
}
func (f monitorFixtures) install(old *MonitorView, keys ...string) (*MonitorView, map[string]any, error) {
	h := f.header(old == nil)
	page := testMonitorPage(h, f.payload(keys))
	return receiveMonitorBatch(h, f.Selection, old, func(map[string]any) (*monitorDocument, error) { return page, nil }, nil)
}
func (f monitorFixtures) base(t *testing.T) *MonitorView {
	t.Helper()
	v, ack, err := f.install(nil, f.Baseline...)
	if err != nil || ack["position"] != v.Position() {
		t.Fatal(ack, err)
	}
	return v
}
func monitorViewHash(t *testing.T, v *MonitorView) string {
	t.Helper()
	hash := sha256.New()
	if n, err := v.WriteTo(hash); err != nil || n == 0 {
		t.Fatal(n, err)
	}
	return hex.EncodeToString(hash.Sum(nil))
}

const firstLeaf = "/预报/甲"
const nextLeaf = "/预报/乙"

func TestMonitorViewVectors(t *testing.T) {
	f := monitorCases(t)
	v := f.base(t)
	want := monitorChecksum(f.payload(f.Baseline))
	for _, row := range f.Cases {
		t.Run(row.ID, func(t *testing.T) {
			after, ack, err := f.install(v, row.Records...)
			if (err == nil) != row.Valid || (after != nil) != row.Valid || (ack != nil) != row.Valid {
				t.Fatalf("valid=%v err=%v", row.Valid, err)
			}
			if v.Position().Tree != 7 || monitorViewHash(t, v) != want {
				t.Fatal("previous state changed")
			}
			if !row.Valid {
				return
			}
			if after.Position().Tree != 8 || ack["position"] != after.Position() {
				t.Fatal("incomplete target")
			}
			task, _ := after.Node(firstLeaf)
			switch row.ID {
			case "clear":
				params, _ := after.Parameters(firstLeaf)
				if task.LastCheck != nil || task.SubmissionUnknown || len(params) != 1 || params["ROOT"]["value"] != "根" {
					t.Fatal("incorrect clear")
				}
				if v.node(nextLeaf) != after.node(nextLeaf) || &v.order[0] != &after.order[0] || !slices.Equal(after.ChangedPaths(), []string{firstLeaf}) {
					t.Fatal("copied unchanged rows")
				}
			case "attempt":
				if task.AttemptID != "new" || !slices.Equal(after.RemovedPaths(), []string{firstLeaf}) {
					t.Fatal("wrong attempt")
				}
			case "newFlow":
				if after.FlowGenerations()["/预报"] != "g2" || len(after.RemovedPaths()) != 3 {
					t.Fatal("generation not replaced")
				}
			case "reorder":
				if !slices.Equal(after.Paths(), []string{"/预报", nextLeaf, firstLeaf}) {
					t.Fatal(after.Paths())
				}
			case "empty":
				if len(after.ChangedPaths()) != 0 || monitorViewHash(t, after) != want {
					t.Fatal("empty projection changed")
				}
			}
		})
	}
}

func TestMonitorDetachedLookups(t *testing.T) {
	f := monitorCases(t)
	v := f.base(t)
	if v.Len() != 3 || v.SessionID() != "service" || v.MonitorID() != "reader" || v.SelectionHash() != f.Selection.digest() || v.AsOf() != f.header(true).AsOf || v.EstimatedBytes() == 0 || v.ScopeGuard() != "" {
		t.Fatal("metadata mismatch")
	}
	params, err := v.Parameters(firstLeaf)
	if err != nil || params["ROOT"]["source_path"] != firstLeaf || params["ROOT"]["value"] != nil || params["BIG"]["value"] != json.Number("9007199254740993") || params["ZERO"]["value"] != false || params["CITY"]["value"] != "南京\u2028北" {
		t.Fatal(err, params)
	}
	if _, ok := params["SECRET"]["value"]; ok || params["SECRET"]["redacted"] != true {
		t.Fatal("redaction")
	}
	if _, ok := v.Node("/"); ok {
		t.Fatal("outside scope")
	}
	if _, err := v.Parameters("/"); err == nil {
		t.Fatal("missing node")
	}
	node, _ := v.Node(firstLeaf)
	if node.Extension() != nil || node.LastCheck.Reason != "submission_unknown" || !node.SubmissionUnknown {
		t.Fatal("missing evidence")
	}
	parent, _ := v.Node("/预报")
	parent.ChildPaths[0] = ""
	v.Paths()[0] = ""
	v.FlowGenerations()["/预报"] = "new"
	v.Selection().FieldGroups[0] = ""
	v.Service()["status"] = "halted"
	v.AncestorContext()[0]["source_path"] = "/x"
	node.LastCheck.Reason = "other"
	params["ROOT"]["source_path"] = ""
	node.Record()["groups"] = nil
	node, _ = v.Node(firstLeaf)
	parent, _ = v.Node("/预报")
	params, _ = v.Parameters(firstLeaf)
	if node.LastCheck.Reason != "submission_unknown" || v.Paths()[0] != "/预报" || v.Selection().FieldGroups[0] != "summary" || parent.ChildPaths[0] != firstLeaf || v.FlowGenerations()["/预报"] != "g1" || v.AncestorContext()[0]["source_path"] != "/" || v.Service()["status"] != "running" || params["ROOT"]["source_path"] != firstLeaf || node.Record()["groups"] == nil {
		t.Fatal("lookup leaked mutable storage")
	}
}

func TestMonitorWidePages(t *testing.T) {
	for _, reason := range []string{"ok", "cursor", "offset", "truncated", "blob", "digest", "proof", "index", "owner", "batch", "budget", "expired", "cancel", "count", "context"} {
		t.Run(reason, func(t *testing.T) {
			f := monitorCases(t)
			v := f.base(t)
			h := f.header(false)
			ctx := f.payload([]string{"c"})
			wide := bytes.Replace(f.payload([]string{"a"}), []byte("南京"), bytes.Repeat([]byte("气"), QueryMaxChunkBytes*2), 1)
			all := append(slices.Clone(ctx), wide...)
			page := testMonitorPage(h, ctx)
			cursor := "next"
			if reason == "cursor" {
				cursor = h.Cursor
			}
			page.NextCursor = &cursor
			page.Proof = nil
			last := testMonitorPage(h, all)
			last.Index = 1
			last.Count = 1
			last.Blob = &monitorBlob{"wide", len(wide), monitorChecksum(wide)}
			last.Payload = nil
			switch reason {
			case "digest":
				last.Blob.SHA256 = monitorChecksum(all)
			case "proof":
				last.Proof.Count++
			case "index":
				last.Index++
			case "owner":
				page.MonitorID = "new"
			case "batch":
				last.BatchID = "new"
			case "budget":
				v.size = FullSnapshotAssemblyBudget - len(ctx) - len(wide) + 1
			case "count":
				last.Count++
			case "context":
				v.size = FullSnapshotAssemblyBudget
			}
			prog := 0
			call := func(req map[string]any) (*monitorDocument, error) {
				if req["op"] == "page" {
					if req["cursor"] == "first" {
						return page, nil
					}
					if reason == "expired" {
						return &monitorDocument{Op: "error", Code: "expired"}, nil
					}
					if reason == "cancel" {
						return nil, io.EOF
					}
					return last, nil
				}
				if reason == "budget" {
					t.Fatal("allocated excess blob")
				}
				offset := req["offset"].(int)
				b := *last.Blob
				p := *h
				p.Op = "part"
				p.Blob = &b
				p.Offset = offset
				p.Payload = wide[offset:min(offset+QueryMaxChunkBytes, len(wide))]
				switch reason {
				case "offset":
					p.Offset++
				case "truncated":
					p.Payload = p.Payload[1:]
				case "blob":
					b.BlobID = "other"
				}
				return &p, nil
			}
			after, ack, err := receiveMonitorBatch(h, f.Selection, v, call, func(p, n, b int) {
				prog = p
				if p != n || b > len(all) {
					t.Fatal("progress")
				}
			})
			if reason == "ok" {
				if err != nil || ack["proof"] != *last.Proof || prog != 2 {
					t.Fatal(err, prog)
				}
				params, _ := after.Parameters(firstLeaf)
				if !strings.HasPrefix(params["CITY"]["value"].(string), strings.Repeat("气", QueryMaxChunkBytes*2)) {
					t.Fatal("wide field lost")
				}
			} else if err == nil || after != nil || ack != nil {
				t.Fatal("corrupt transfer installed")
			}
			if (reason == "budget" || reason == "context") && !errors.Is(err, errMonitorBudget) {
				t.Fatal(err)
			}
			if monitorViewHash(t, v) != monitorChecksum(f.payload(f.Baseline)) {
				t.Fatal("old state lost")
			}
		})
	}
}

func TestMonitorBeforeIOAndAssemblyLimit(t *testing.T) {
	f := monitorCases(t)
	v := f.base(t)
	for _, cause := range []string{"source", "session", "baseline", "selection", "monitor"} {
		h := f.header(cause == "baseline")
		switch cause {
		case "session":
			h.SessionID = "new"
		case "monitor":
			h.MonitorID = "new"
		case "source":
			h.Source.Observation++
		case "selection":
			h.SelectionHash = "other"
		}
		if _, _, err := receiveMonitorBatch(h, f.Selection, v, func(map[string]any) (*monitorDocument, error) { panic("unexpected I/O") }, nil); err == nil {
			t.Fatal(cause)
		}
	}
	for _, delta := range []int{-1, 0, 1} {
		d, _ := newMonitorDraft(f.header(true), f.Selection, nil)
		d.held = FullSnapshotAssemblyBudget - v.EstimatedBytes() + delta
		var err error
		for _, key := range f.Baseline {
			if err = d.consume(f.payload([]string{key})); err != nil {
				break
			}
		}
		if (err != nil) != (delta > 0) {
			t.Fatal(delta, err)
		}
	}
}

func TestMonitorPluginAndDepth(t *testing.T) {
	f := monitorCases(t)
	f.Lines["a"] = strings.Replace(f.Lines["a"], "takler.task", "plugin.x", 1)
	f.Lines["a"] = strings.Replace(f.Lines["a"], "Z\",null],null]", "Z\",false],{\"雪量\":42}]", 1)
	v := f.base(t)
	node, _ := v.Node(firstLeaf)
	node.Extension()["雪量"] = nil
	*node.LastCheck.Completion = true
	node, _ = v.Node(firstLeaf)
	if node.Extension()["雪量"] != json.Number("42") || *node.LastCheck.Completion {
		t.Fatal("plugin mutability")
	}
	for _, key := range []string{"secret", "-", "Job_Password", "●"} {
		f.Lines["bad"] = strings.Replace(f.Lines["a"], "雪量", key, 1)
		if _, _, err := f.install(nil, "c", "f", "bad", "b"); err == nil {
			t.Fatal(key)
		}
	}
	depth := 0
	f.Selection.Depth = &depth
	if _, _, err := f.install(nil, f.Baseline...); err == nil {
		t.Fatal("depth ignored")
	}
	only, _, err := f.install(nil, "c", "noChildren")
	depth++
	if err != nil || *only.Selection().Depth != 0 {
		t.Fatal("selection alias", err)
	}
}

// The paired Python producer runs the native and reference encoders and
// independently checks every installed version before writing each trace.
func TestMonitorPythonTraces(t *testing.T) {
	path := os.Getenv("TAKLER_MONITOR_TRACES")
	if path == "" {
		t.Skip("paired monitor traces not provided")
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(nil, 16<<20)
	selection := MonitorSelection{ScopePath: "/", FieldGroups: monitorGroups}
	var sequences, batches int
	for scanner.Scan() {
		var trace struct {
			Batches []struct{ Header, Page, Installed string }
		}
		if err := json.Unmarshal(scanner.Bytes(), &trace); err != nil {
			t.Fatal(err)
		}
		if len(trace.Batches) == 0 {
			t.Fatal("empty trace")
		}
		var v *MonitorView
		for _, batch := range trace.Batches {
			h, err := decodeMonitor([]byte(batch.Header), false)
			if err != nil {
				t.Fatal(err)
			}
			page, err := decodeMonitor([]byte(batch.Page), false)
			if err != nil {
				t.Fatal(err)
			}
			v, _, err = receiveMonitorBatch(h, selection, v, func(map[string]any) (*monitorDocument, error) { return page, nil }, nil)
			if err != nil || monitorViewHash(t, v) != batch.Installed {
				t.Fatal(sequences, batches, err)
			}
			batches++
		}
		sequences++
	}
	if scanner.Err() != nil || sequences != 100 {
		t.Fatal(sequences, scanner.Err())
	}
	t.Logf("%d sequences, %d verified installations", sequences, batches)
}
