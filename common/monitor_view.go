package common

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"hash/maphash"
	"io"
	"maps"
	"slices"
)

// MonitorCheck is evidence of the last actual check for this node identity.
// Missing evidence does not establish successful submission.
type MonitorCheck struct {
	Reason     string
	Tree       int64
	CheckedAt  string
	Completion *bool
}

// MonitorNode is a detached summary. Empty identity strings mean absent.
// Record retains the exact distinction between missing, null and redacted.
type MonitorNode struct {
	Path, ParentPath                string
	ChildPaths                      []string
	Name, NodeKind, TypeID, Status  string
	Suspended                       bool
	DefinitionGeneration, AttemptID string
	SubmissionUnknown               bool
	LastCheck                       *MonitorCheck
	fields                          []string
	raw                             string
	size                            int
}

func (n MonitorNode) Record() map[string]any {
	var record []any
	if queryDecode([]byte(n.raw), &record) != nil {
		return nil
	}
	row, _ := fullExpand(record[1].([]any), n.fields)
	return row
}
func (n MonitorNode) Extension() map[string]any {
	var record []any
	if queryDecode([]byte(n.raw), &record) != nil {
		return nil
	}
	extension, _ := record[3].(map[string]any)
	return extension
}

// Copy only modified buckets. No link from an installed view retains a
// predecessor or a chain of overlays. Ranks are shared for ordinary updates.
const monitorShards = 512

var monitorSeed = maphash.MakeSeed()

func monitorBucket(path string) int { return int(maphash.String(monitorSeed, path) % monitorShards) }

type MonitorView struct {
	selection                                 MonitorSelection
	sessionID, monitorID, selectionHash, asOf string
	position                                  MonitorPosition
	context                                   string
	shards                                    [monitorShards]map[string]*MonitorNode
	order, changed, removed                   []string
	ranks                                     map[string]int
	generations                               map[string]string
	size                                      int
}

func (s MonitorSelection) clone() MonitorSelection {
	s.FieldGroups = slices.Clone(s.FieldGroups)
	if s.Depth != nil {
		depth := *s.Depth
		s.Depth = &depth
	}
	return s
}

func (v *MonitorView) Selection() MonitorSelection        { return v.selection.clone() }
func (v *MonitorView) SessionID() string                  { return v.sessionID }
func (v *MonitorView) MonitorID() string                  { return v.monitorID }
func (v *MonitorView) SelectionHash() string              { return v.selectionHash }
func (v *MonitorView) AsOf() string                       { return v.asOf }
func (v *MonitorView) Position() MonitorPosition          { return v.position }
func (v *MonitorView) Len() int                           { return len(v.order) }
func (v *MonitorView) EstimatedBytes() int                { return v.size }
func (v *MonitorView) Paths() []string                    { return slices.Clone(v.order) }
func (v *MonitorView) ChangedPaths() []string             { return slices.Clone(v.changed) }
func (v *MonitorView) RemovedPaths() []string             { return slices.Clone(v.removed) }
func (v *MonitorView) FlowGenerations() map[string]string { return maps.Clone(v.generations) }
func (v *MonitorView) node(path string) *MonitorNode      { return v.shards[monitorBucket(path)][path] }
func (v *MonitorView) Node(path string) (MonitorNode, bool) {
	original := v.node(path)
	if original == nil {
		return MonitorNode{}, false
	}
	node := *original
	node.ChildPaths = slices.Clone(node.ChildPaths)
	if node.LastCheck != nil {
		check := *node.LastCheck
		if check.Completion != nil {
			b := *check.Completion
			check.Completion = &b
		}
		node.LastCheck = &check
	}
	return node, true
}
func (v *MonitorView) metadata() []any {
	var item []any
	_ = queryDecode([]byte(v.context), &item)
	return item
}
func (v *MonitorView) Service() map[string]any {
	service, _ := v.metadata()[2].(map[string]any)
	return service
}
func (v *MonitorView) ScopeGuard() string {
	guard, _ := v.metadata()[3].(string)
	return guard
}
func (v *MonitorView) AncestorContext() []map[string]any {
	rows := v.metadata()[1].([]any)
	result := make([]map[string]any, len(rows))
	for i, v := range rows {
		result[i] = v.(map[string]any)
	}
	return result
}

// ParameterSources returns detached user and generated entries, nearest first.
func (v *MonitorView) ParameterSources(path string) ([]map[string]any, error) {
	if !slices.Contains(v.selection.FieldGroups, "parameters") {
		return nil, &MonitorError{"unsupported_capability"}
	}
	var result []map[string]any
	for {
		node := v.node(path)
		if node == nil {
			return nil, &MonitorError{"stale_identity"}
		}
		source := node.Record()["groups"].(map[string]any)["parameters"].(map[string]any)
		source["source_path"] = path
		result = append(result, source)
		if path == v.selection.ScopePath {
			break
		}
		path = node.ParentPath
	}
	return append(result, v.AncestorContext()...), nil
}

// Parameters resolves names once, including values shadowed by null or redaction.
func (v *MonitorView) Parameters(path string) (map[string]map[string]any, error) {
	sources, err := v.ParameterSources(path)
	if err != nil {
		return nil, err
	}
	result := make(map[string]map[string]any)
	for _, source := range sources {
		for _, key := range []string{"user", "generated"} {
			for _, entry := range source[key].([]any) {
				item := entry.(map[string]any)
				name := item["name"].(string)
				if _, ok := result[name]; !ok {
					result[name] = item
				}
			}
		}
	}
	return result, nil
}

// WriteTo exports only installed public records in target preorder, without
// credentials, reader IDs, cursors or any other transfer metadata.
func (v *MonitorView) WriteTo(w io.Writer) (int64, error) {
	var total int64
	write := func(line string) error {
		n, err := io.WriteString(w, line)
		total += int64(n)
		if err == nil && n != len(line) {
			return io.ErrShortWrite
		}
		return err
	}
	if err := write(v.context); err != nil {
		return total, err
	}
	for _, path := range v.order {
		if err := write(v.node(path).raw); err != nil {
			return total, err
		}
	}
	return total, nil
}

type monitorDraft struct {
	view        *MonitorView
	previous    *MonitorView
	dirty       [monitorShards]bool
	updates     map[string]bool
	held, count int
	structural  bool
}

var (
	errMonitorBatch  = &MonitorError{"invalid_batch"}
	errMonitorBudget = &MonitorError{"resource_exhausted"}
)

func newMonitorDraft(h *monitorDocument, s MonitorSelection, old *MonitorView) (*monitorDraft, error) {
	if h.Op != "batch" || h.SelectionHash != s.digest() || (old == nil) != (h.Source == nil) {
		return nil, errMonitorBatch
	}
	v := &MonitorView{sessionID: h.SessionID, monitorID: h.MonitorID, selectionHash: h.SelectionHash, position: h.Target, asOf: h.AsOf, selection: s.clone()}
	d := &monitorDraft{view: v, previous: old, updates: make(map[string]bool), structural: old == nil}
	if old != nil {
		if old.sessionID != h.SessionID || old.monitorID != h.MonitorID || old.selectionHash != h.SelectionHash || old.position != *h.Source {
			return nil, errMonitorBatch
		}
		v.shards = old.shards
		v.size = old.size - len(old.context)
		d.held = old.size
		d.count = old.Len()
	}
	return d, nil
}

func (d *monitorDraft) bucket(path string) map[string]*MonitorNode {
	index := monitorBucket(path)
	if !d.dirty[index] {
		bucket := d.view.shards[index]
		if bucket == nil {
			bucket = make(map[string]*MonitorNode)
		} else {
			bucket = maps.Clone(bucket)
		}
		d.view.shards[index] = bucket
		d.dirty[index] = true
	}
	return d.view.shards[index]
}

func (d *monitorDraft) remove(item []any) error {
	path, _ := item[1].(string)
	node := d.view.node(path)
	if d.previous == nil || len(d.updates) != 0 || node == nil || monitorOptional(node.DefinitionGeneration) != item[2] || monitorOptional(node.AttemptID) != item[3] {
		return errMonitorBatch
	}
	stack := []string{path}
	for len(stack) > 0 {
		key := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		old := d.view.node(key)
		if old == nil {
			return errMonitorBatch
		}
		stack = append(stack, old.ChildPaths...)
		d.view.size -= old.size
		d.count--
		delete(d.bucket(key), key)
		d.view.removed = append(d.view.removed, key)
	}
	return nil
}

func (d *monitorDraft) put(item []any, line []byte) error {
	v := d.view
	node, ok := decodeMonitorNode(item, v.selection, v.position.Tree)
	if !ok || d.updates[node.Path] || node.Path != v.selection.ScopePath && v.node(node.ParentPath) == nil {
		return errMonitorBatch
	}
	before := v.node(node.Path)
	if before != nil {
		if node.DefinitionGeneration != before.DefinitionGeneration || node.AttemptID != before.AttemptID || node.NodeKind != before.NodeKind || node.TypeID != before.TypeID {
			return errMonitorBatch
		}
		v.size -= before.size
	} else {
		d.count++
		if !d.structural {
			before = d.previous.node(node.Path)
		}
	}
	if !d.structural && (before == nil || before.NodeKind != node.NodeKind || before.DefinitionGeneration != node.DefinitionGeneration || !slices.Equal(before.ChildPaths, node.ChildPaths)) {
		d.structural = true
	}
	node.size = len(line) + 512 + len(node.Path)
	for _, child := range node.ChildPaths {
		node.size += len(child)
	}
	d.held += node.size
	if d.held > FullSnapshotAssemblyBudget {
		return errMonitorBudget
	}
	v.size += node.size
	node.raw = string(line)
	d.bucket(node.Path)[node.Path] = node
	d.updates[node.Path] = true
	v.changed = append(v.changed, node.Path)
	return nil
}

func (d *monitorDraft) consume(line []byte) error {
	if len(line) > monitorRecordLimit {
		return errMonitorBudget
	}
	value, err := strictWireJSON(line)
	item, ok := value.([]any)
	if err != nil || !ok || len(item) != 4 || !validMonitorValues(item) {
		return errMonitorBatch
	}
	if d.view.context == "" {
		if item[0] != "context" || !monitorContext(item, d.view.selection) {
			return errMonitorBatch
		}
		d.held += len(line)
		if d.held > FullSnapshotAssemblyBudget {
			return errMonitorBudget
		}
		d.view.size += len(line)
		d.view.context = string(line)
		return nil
	}
	switch item[0] {
	case "remove":
		return d.remove(item)
	case "put":
		return d.put(item, line)
	}
	return errMonitorBatch
}

func (d *monitorDraft) finish() error {
	v := d.view
	slices.Sort(v.removed)
	if !d.structural && !slices.ContainsFunc(v.removed, func(key string) bool { return !d.updates[key] }) {
		last := -1
		for _, path := range v.changed {
			rank := d.previous.ranks[path]
			if rank <= last {
				return errMonitorBatch
			}
			last = rank
		}
		v.ranks, v.order, v.generations = d.previous.ranks, d.previous.order, d.previous.generations
		return nil
	}

	v.ranks = make(map[string]int, d.count)
	v.order = make([]string, 0, d.count)
	v.generations = make(map[string]string)
	stack := []string{v.selection.ScopePath}
	next := 0
	for len(stack) > 0 {
		key := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		node := v.node(key)
		if node == nil {
			return errMonitorBatch
		}
		if node.DefinitionGeneration != "" {
			flow := key
			for monitorParent(flow) != "/" {
				flow = monitorParent(flow)
			}
			if g, ok := v.generations[flow]; ok && g != node.DefinitionGeneration {
				return errMonitorBatch
			}
			v.generations[flow] = node.DefinitionGeneration
		}
		if d.updates[key] {
			if next >= len(v.changed) || v.changed[next] != key {
				return errMonitorBatch
			}
			next++
		}
		v.ranks[key] = len(v.order)
		v.order = append(v.order, key)
		for i := len(node.ChildPaths) - 1; i >= 0; i-- {
			stack = append(stack, node.ChildPaths[i])
		}
	}
	if len(v.order) != d.count || next != len(v.changed) {
		return errMonitorBatch
	}
	if d.previous == nil {
		v.changed = v.order
	}
	return nil
}

type monitorCall func(map[string]any) (*monitorDocument, error)
type monitorProgress func(pages, records, size int)

func (d *monitorDocument) request(op string) map[string]any {
	req := map[string]any{"op": op, "version": 1, "session_id": d.SessionID, "monitor_id": d.MonitorID, "selection_hash": d.SelectionHash}
	if op == "page" || op == "chunk" || op == "ack" {
		req["batch_id"] = d.BatchID
	}
	return req
}
func (d *monitorDocument) matches(other *monitorDocument) bool {
	return d.SessionID == other.SessionID && d.MonitorID == other.MonitorID && d.SelectionHash == other.SelectionHash
}
func (d *monitorDocument) get(call monitorCall, req map[string]any, expected string) (*monitorDocument, error) {
	reply, err := call(req)
	if err != nil {
		return nil, err
	}
	if reply.Op == "error" {
		return nil, &MonitorError{reply.Code}
	}
	if reply.Op != expected || !d.matches(reply) || d.BatchID != reply.BatchID {
		return nil, errMonitorBatch
	}
	return reply, nil
}
func (h *monitorDocument) readBlob(call monitorCall, blob monitorBlob) ([]byte, error) {
	payload := make([]byte, 0, blob.Size)
	for len(payload) < blob.Size {
		req := h.request("chunk")
		req["blob_id"], req["offset"] = blob.BlobID, len(payload)
		part, err := h.get(call, req, "part")
		if err != nil {
			return nil, err
		}
		if part.Blob == nil || *part.Blob != blob || part.Offset != len(payload) || len(part.Payload) != min(QueryMaxChunkBytes, blob.Size-len(payload)) {
			return nil, errMonitorBatch
		}
		payload = append(payload, part.Payload...)
	}
	sum := sha256.Sum256(payload)
	if hex.EncodeToString(sum[:]) != blob.SHA256 {
		return nil, errMonitorBatch
	}
	return payload, nil
}

// receiveMonitorBatch returns an unsent acknowledgement. The session must
// publish the view first. No intermediate view can escape on a failed page.
func receiveMonitorBatch(h *monitorDocument, s MonitorSelection, old *MonitorView, call monitorCall, progress monitorProgress) (*MonitorView, map[string]any, error) {
	d, err := newMonitorDraft(h, s, old)
	if err != nil {
		return nil, nil, err
	}
	cursor := h.Cursor
	digest := sha256.New()
	var proof monitorProof
	for i := 0; ; i++ {
		req := h.request("page")
		req["cursor"] = cursor
		page, err := h.get(call, req, "data")
		if err != nil {
			return nil, nil, err
		}
		if page.Index != int64(i) {
			return nil, nil, errMonitorBatch
		}
		data := page.Payload
		if b := page.Blob; b != nil {
			if proof.Size+b.Size > FullSnapshotEncodedBudget || d.held+b.Size > FullSnapshotAssemblyBudget {
				return nil, nil, errMonitorBudget
			}
			data, err = h.readBlob(call, *b)
			if err != nil {
				return nil, nil, err
			}
		}
		proof.Size += len(data)
		if proof.Size > FullSnapshotEncodedBudget {
			return nil, nil, errMonitorBudget
		}
		digest.Write(data)
		for range page.Count {
			i := bytes.IndexByte(data, '\n')
			if i < 0 {
				return nil, nil, errMonitorBatch
			}
			if err = d.consume(data[:i+1]); err != nil {
				return nil, nil, err
			}
			data = data[i+1:]
		}
		if len(data) != 0 {
			return nil, nil, errMonitorBatch
		}
		proof.Count += page.Count
		if progress != nil {
			progress(i+1, proof.Count, proof.Size)
		}
		if page.NextCursor == nil {
			proof.SHA256 = hex.EncodeToString(digest.Sum(nil))
			if page.Proof == nil || *page.Proof != proof {
				return nil, nil, errMonitorBatch
			}
			break
		}
		if *page.NextCursor == cursor {
			return nil, nil, errMonitorBatch
		}
		cursor = *page.NextCursor
	}
	if err := d.finish(); err != nil {
		return nil, nil, err
	}
	ack := h.request("ack")
	ack["position"], ack["proof"] = h.Target, proof
	return d.view, ack, nil
}
